package dbos

import (
	"context"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testCallTimeout is the system-database call timeout of the runtimes behind
// the stalling proxy. It keeps each test well under a minute.
const testCallTimeout = 2 * time.Second

// stallingProxy forwards TCP connections to a database. stallOpenConnections
// makes the connections open at that moment stop answering, as a connection
// whose peer vanished without a FIN or RST does: what either side sends is
// dropped, and neither side sees the connection close. Connections accepted
// later are forwarded as usual.
type stallingProxy struct {
	listener net.Listener
	target   string

	mu    sync.Mutex
	conns []*proxiedConn
}

type proxiedConn struct {
	client, server net.Conn
	stalled        atomic.Bool
	closeOnce      sync.Once
}

func newStallingProxy(t *testing.T, target string) *stallingProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &stallingProxy{listener: listener, target: target}
	go p.serve()
	t.Cleanup(p.close)
	return p
}

func (p *stallingProxy) serve() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", p.target)
		if err != nil {
			client.Close()
			continue
		}
		pc := &proxiedConn{client: client, server: server}
		p.mu.Lock()
		p.conns = append(p.conns, pc)
		p.mu.Unlock()
		go pc.pipe(server, client)
		go pc.pipe(client, server)
	}
}

// pipe copies src to dst until either side closes. Once the connection is
// stalled it keeps reading src, so it still sees a close, but drops the bytes.
func (pc *proxiedConn) pipe(dst, src net.Conn) {
	defer pc.close()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 && !pc.stalled.Load() {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (pc *proxiedConn) close() {
	pc.closeOnce.Do(func() {
		pc.client.Close()
		pc.server.Close()
	})
}

// stallOpenConnections stalls every connection open now and returns how many.
func (p *stallingProxy) stallOpenConnections() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pc := range p.conns {
		pc.stalled.Store(true)
	}
	return len(p.conns)
}

func (p *stallingProxy) close() {
	p.listener.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pc := range p.conns {
		pc.close()
	}
}

// urlThrough returns databaseURL with its host replaced by the proxy's address.
func (p *stallingProxy) urlThrough(t *testing.T, databaseURL string) string {
	t.Helper()
	u, err := url.Parse(databaseURL)
	require.NoError(t, err)
	u.Host = p.listener.Addr().String()
	return u.String()
}

// newProxyToTestDatabase resets the test database and starts a stalling proxy
// in front of it. It returns the proxy and the direct database URL.
func newProxyToTestDatabase(t *testing.T) (*stallingProxy, string) {
	t.Helper()
	skipIfSqlite(t, "the stalling proxy sits on a TCP connection")
	databaseURL := backendDatabaseURL(t)
	resetTestDatabase(t, databaseURL)
	u, err := url.Parse(databaseURL)
	require.NoError(t, err)
	host := u.Host
	if u.Port() == "" {
		host = net.JoinHostPort(u.Hostname(), "5432")
	}
	return newStallingProxy(t, host), databaseURL
}

// The queue runner, the status writes of the workflows it starts and the
// supervisor all reach the database through the proxy. After every open
// connection stalls, each call on one of them must fail at its call timeout and
// leave the connection behind, so the runner keeps dequeuing and running work
// on new connections.
func TestQueueRunnerRecoversFromStalledConnections(t *testing.T) {
	proxy, databaseURL := newProxyToTestDatabase(t)

	worker := setupDBOS(t, setupDBOSOptions{
		databaseURL:         proxy.urlThrough(t, databaseURL),
		systemDBCallTimeout: testCallTimeout,
	})
	queue, err := RegisterQueue(worker, "stalled-connection-queue")
	require.NoError(t, err)
	RegisterWorkflow(worker, func(ctx Context, input string) (string, error) {
		return "done " + input, nil
	}, WithWorkflowName("StalledConnectionWorkflow"))
	require.NoError(t, Launch(worker))

	// The client talks to the database directly; only the worker is behind the
	// proxy.
	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: databaseURL})
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 10*time.Second) })

	run := func(input string) (time.Duration, error) {
		start := time.Now()
		handle, err := Enqueue[string](client, queue.GetName(), "StalledConnectionWorkflow", input)
		if err != nil {
			return 0, err
		}
		got, err := handle.GetResult(WithHandleTimeout(30 * time.Second))
		if err != nil {
			return time.Since(start), err
		}
		assert.Equal(t, "done "+input, got)
		return time.Since(start), nil
	}

	// Fill the worker's pool with connections that have carried a whole
	// workflow, then stall them all.
	_, err = run("warm-up")
	require.NoError(t, err)
	stalled := proxy.stallOpenConnections()
	require.Positive(t, stalled)

	took, err := run("after-stall")
	require.NoError(t, err, "the queue runner did not get past %d stalled connections", stalled)
	t.Logf("%d connections stalled; the next workflow finished in %s", stalled, took)

	// Every stalled connection has been dropped or is idle and dropped on its
	// next use, so the worker keeps going.
	for _, input := range []string{"next-1", "next-2", "next-3"} {
		_, err := run(input)
		require.NoError(t, err)
	}
}

// The enqueuer (an API process that enqueues and awaits without launching)
// reaches the database through the proxy. When its connections stall, the
// result poll and the next enqueue must each fail at the call timeout and run
// again on a new connection, instead of blocking until the caller's own
// timeout or failing.
func TestEnqueuerRecoversFromStalledConnections(t *testing.T) {
	proxy, databaseURL := newProxyToTestDatabase(t)

	worker := setupDBOS(t, setupDBOSOptions{databaseURL: databaseURL})
	queue, err := RegisterQueue(worker, "stalled-poll-queue")
	require.NoError(t, err)
	release := make(chan struct{})
	RegisterWorkflow(worker, func(ctx Context, input string) (string, error) {
		<-release
		return "done " + input, nil
	}, WithWorkflowName("StalledPollWorkflow"))
	require.NoError(t, Launch(worker))

	enqueuer := setupDBOS(t, setupDBOSOptions{
		databaseURL:         proxy.urlThrough(t, databaseURL),
		systemDBCallTimeout: testCallTimeout,
	})

	handle, err := Enqueue[string](enqueuer, queue.GetName(), "StalledPollWorkflow", "render")
	require.NoError(t, err)
	stalled := proxy.stallOpenConnections()
	require.Positive(t, stalled)
	close(release)

	start := time.Now()
	got, err := handle.GetResult(WithHandleTimeout(30*time.Second), WithHandlePollingInterval(100*time.Millisecond))
	require.NoError(t, err, "the result poll did not get past %d stalled connections", stalled)
	assert.Equal(t, "done render", got)
	t.Logf("%d connections stalled; the result arrived after %s", stalled, time.Since(start))

	// Stall the connections the poll moved to, then enqueue on one of them.
	stalled = proxy.stallOpenConnections()
	start = time.Now()
	handle, err = Enqueue[string](enqueuer, queue.GetName(), "StalledPollWorkflow", "second render")
	require.NoError(t, err, "the enqueue did not get past %d stalled connections", stalled)
	got, err = handle.GetResult(WithHandleTimeout(30*time.Second), WithHandlePollingInterval(100*time.Millisecond))
	require.NoError(t, err)
	assert.Equal(t, "done second render", got)
	t.Logf("%d connections stalled; the second render was enqueued and awaited in %s", stalled, time.Since(start))
}
