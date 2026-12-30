// Command loopback runs the supplied NPS and NPC executables with disposable
// fixtures. Run in an isolated environment, never against a service install.
// See docs/performance.md for paired baseline and comparison commands.
package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/ioutil"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var procs []*exec.Cmd
var restartServer = flag.Bool("restart", false, "restart the isolated local test server")
var originHTTP string
var key string
var httpPayload = bytes.Repeat([]byte{42}, 512)
var srvPort, tcpPort, udpPort, httpPort, socksPort, proxyPort int
var hostCount = flag.Int("hosts", 1024, "fixture virtual hosts")
var crypt = flag.Bool("crypt", false, "TLS between peers")
var compress = flag.Bool("compress", false, "compression")
var rateLimit = flag.Int("rate", 0, "KiB/s")
var parallel = flag.Int("parallel", 64, "concurrent clients per mode")
var mixed = flag.Bool("mixed", false, "start all selected modes together against one client and server")
var npsFile = flag.String("nps", "", "local server executable")
var npcFile = flag.String("npc", "", "local client executable")
var transport = flag.String("type", "tcp", "tcp or kcp")
var test = flag.String("test", "short,tcp,udp,http,large", "tests")
var scale = flag.Int("scale", 1, "scale")
var loglevel = flag.Int("log", 3, "Logging")
var tmp string

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func addr(p int) string { return fmt.Sprintf("127.0.0.1:%d", p) }

var inuse = map[int]bool{}

// Keep listener ports out of the small ephemeral pool used by some WSL
// environments. Probe only by binding a temporary loopback socket.
func getPort(network string) int {
	for i := 0; i < 50; i++ {
		var b [2]byte
		_, err := rand.Read(b[:])
		must(err)
		p := 16000 + int(binary.LittleEndian.Uint16(b[:]))%15000
		if inuse[p] {
			continue
		}
		if network == "tcp" {
			l, err := net.Listen("tcp4", addr(p))
			if err != nil {
				continue
			}
			l.Close()
		} else {
			l, err := net.ListenPacket("udp4", addr(p))
			if err != nil {
				continue
			}
			l.Close()
		}
		inuse[p] = true
		return p
	}
	panic("could not reserve a loopback listener")
}

func echoListener() net.Listener {
	l, err := net.Listen("tcp4", addr(getPort("tcp")))
	must(err)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() { defer c.Close(); io.Copy(c, c) }()
		}
	}()
	return l
}

func start(file string, args ...string) {
	cmd := exec.Command(file, args...)
	cmd.Dir = tmp
	out, err := os.Create(filepath.Join(tmp, filepath.Base(file)+".log"))
	must(err)
	cmd.Stderr = out
	cmd.Stdout = out
	must(cmd.Start())
	procs = append(procs, cmd)
	out.Close()
}

// Only processes started by this test, and its own temp directory, are removed.
func shutdown() {
	for i := len(procs) - 1; i >= 0; i-- {
		c := procs[i]
		c.Process.Kill()
		c.Wait()
		if c.ProcessState != nil && c.ProcessState.ExitCode() > 0 {
			b, _ := ioutil.ReadFile(filepath.Join(tmp, filepath.Base(c.Path)+".log"))
			if pos := bytes.Index(b, []byte("panic:")); pos >= 0 {
				b = b[pos:]
				if len(b) > 2500 {
					b = b[:2500]
				}
			} else if len(b) > 2000 {
				b = b[len(b)-2000:]
			}
			fmt.Println("exit log:", filepath.Base(c.Path), c.ProcessState.ExitCode(), strings.ReplaceAll(string(b), key, "..."))
		}
	}
	if tmp != "" && strings.HasPrefix(filepath.Base(tmp), "nps-loopback-") {
		os.RemoveAll(tmp)
	}
}

func seed(filename string, items []map[string]interface{}) {
	f, err := os.Create(filepath.Join(tmp, "conf", filename+".json"))
	must(err)
	defer f.Close()
	e := json.NewEncoder(f)
	for _, m := range items {
		must(e.Encode(m))
		_, err = f.WriteString("*#*")
		must(err)
	}
}

func bin(path string) string {
	dst := filepath.Join(tmp, "bench-"+filepath.Base(path))
	b, err := ioutil.ReadFile(path)
	must(err)
	must(ioutil.WriteFile(dst, b, 0700))
	return dst
}

func newFixtures(tcp, udp, origin string) {
	if _, err := os.Stat("/etc/nps"); !os.IsNotExist(err) {
		panic("require isolated service install path")
	}
	if runtime.GOOS == "windows" {
		if _, err := os.Stat("C:/Program Files/nps"); !os.IsNotExist(err) {
			panic("require isolated service install path")
		}
	}
	var err error
	tmp, err = ioutil.TempDir("", "nps-loopback-")
	must(err)
	must(os.Mkdir(filepath.Join(tmp, "conf"), 0700))
	srvPort = getPort(*transport)
	tcpPort = getPort("tcp")
	udpPort = getPort("udp")
	httpPort = getPort("tcp")
	socksPort = getPort("tcp")
	proxyPort = getPort("tcp")
	b := make([]byte, 16)
	_, err = rand.Read(b)
	must(err)
	key = hex.EncodeToString(b)
	config := fmt.Sprintf("appname=nps\nrunmode=pro\nbridge_port=%d\nbridge_type=%s\nbridge_ip=127.0.0.1\nhttp_proxy_port=%d\nhttp_proxy_ip=127.0.0.1\nweb_port=0\nweb_ip=127.0.0.1\nlog_level=%d\n", srvPort, *transport, httpPort, *loglevel)
	must(ioutil.WriteFile(filepath.Join(tmp, "conf", "nps.conf"), []byte(config), 0600))
	flow := map[string]int{}
	client := map[string]interface{}{"Id": 1, "Status": true, "VerifyKey": key, "Flow": flow, "Cnf": map[string]bool{"Compress": *compress, "Crypt": *crypt}, "RateLimit": *rateLimit}
	seed("clients", []map[string]interface{}{client})
	var tasks, hosts []map[string]interface{}
	for _, v := range []struct {
		mode string
		port int
		to   string
	}{{"tcp", tcpPort, tcp}, {"udp", udpPort, udp}, {"socks5", socksPort, ""}, {"httpProxy", proxyPort, ""}} {
		tasks = append(tasks, map[string]interface{}{"Id": len(tasks) + 1, "Port": v.port, "Mode": v.mode, "Status": true, "Client": client, "ServerIp": "127.0.0.1", "Target": map[string]interface{}{"TargetStr": v.to}, "Flow": flow})
	}
	seed("tasks", tasks)
	for i := 0; i < *hostCount; i++ {
		hosts = append(hosts, map[string]interface{}{"Id": i + 1, "Host": fmt.Sprintf("site-%d.test", i), "Location": "/", "Scheme": "all", "Client": client, "Target": map[string]interface{}{"TargetStr": origin}, "Flow": flow})
	}
	seed("hosts", hosts)
	start(bin(*npsFile))
	for end := time.Now().Add(5 * time.Second); ; {
		c, err := net.DialTimeout("tcp", addr(tcpPort), 100*time.Millisecond)
		if err == nil {
			c.Close()
			break
		}
		if time.Now().After(end) {
			panic("server not ready")
		}
		time.Sleep(20 * time.Millisecond)
	}
	start(bin(*npcFile), "-server="+addr(srvPort), "-vkey="+key, "-type="+*transport, "-log_level="+strconv.Itoa(*loglevel))
	startup := time.Now()
	for end := time.Now().Add(10 * time.Second); ; {
		if r := echoOne("tcp", tcpPort, []byte("warmup"), time.Second*3); r == nil {
			break
		}
		if time.Now().After(end) {
			panic("client not ready")
		}
		time.Sleep(30 * time.Millisecond)
	}
	fmt.Printf("startup-to-first-echo=%v\n", time.Since(startup).Round(time.Millisecond))
}

func echoOne(network string, p int, data []byte, d time.Duration) error {
	c, err := net.DialTimeout(network, addr(p), d)
	if err != nil {
		return err
	}
	defer c.Close()
	return roundtrip(c, data, make([]byte, len(data)), d)
}

func roundtrip(c net.Conn, data, out []byte, d time.Duration) error {
	c.SetDeadline(time.Now().Add(d))
	if _, err := c.Write(data); err != nil {
		return err
	}
	if _, ok := c.(*net.UDPConn); ok {
		n, err := c.Read(out)
		if err != nil {
			return err
		}
		if n != len(data) {
			return fmt.Errorf("UDP datagram length %d, expected %d", n, len(data))
		}
	} else if _, err := io.ReadFull(c, out); err != nil {
		return err
	}
	if !bytes.Equal(data, out) {
		return fmt.Errorf("data mismatch")
	}
	return nil
}

func proxyEcho(mode string, originTCP int, data, out []byte) error {
	p := socksPort
	if mode == "connect" {
		p = proxyPort
	}
	c, err := net.DialTimeout("tcp", addr(p), 4*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	if mode == "connect" {
		_, err = fmt.Fprintf(c, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", addr(originTCP), addr(originTCP))
		if err != nil {
			return err
		}
		resp, err := http.ReadResponse(bufio.NewReader(c), &http.Request{Method: "CONNECT"})
		if err != nil {
			return err
		}
		if resp.StatusCode != 200 {
			return fmt.Errorf("CONNECT resp %d", resp.StatusCode)
		}
	} else {
		_, err = c.Write([]byte{5, 1, 0})
		if err != nil {
			return err
		}
		var b [10]byte
		if _, err = io.ReadFull(c, b[:2]); err != nil {
			return err
		}
		if b[0] != 5 || b[1] != 0 {
			return fmt.Errorf("handshake failed")
		}
		_, err = c.Write([]byte{5, 1, 0, 1, 127, 0, 0, 1, byte(originTCP >> 8), byte(originTCP)})
		if err != nil {
			return err
		}
		if _, err = io.ReadFull(c, b[:]); err != nil {
			return err
		}
		if b[0] != 5 || b[1] != 0 {
			return fmt.Errorf("SOCKS failed")
		}
	}
	return roundtrip(c, data, out, 6*time.Second)
}

func waitForListener(mode string) {
	if mode == "udp" {
		// The TCP warm-up doesn't establish UDP listener readiness.
		warm := time.Now()
		for {
			err := echoOne("udp", udpPort, []byte("ready"), 300*time.Millisecond)
			if err == nil {
				break
			}
			if time.Since(warm) > 5*time.Second {
				panic(fmt.Sprintf("UDP listener not ready: %v", err))
			}
			time.Sleep(5 * time.Millisecond)
		}
		fmt.Printf("udp-listener-wait=%v\n", time.Since(warm))
	}
	if mode == "http" || mode == "socks" || mode == "connect" || mode == "forward" {
		port := httpPort
		if mode == "socks" {
			port = socksPort
		} else if mode != "http" {
			port = proxyPort
		}
		warm := time.Now()
		for {
			c, e := net.DialTimeout("tcp", addr(port), 300*time.Millisecond)
			if e == nil {
				c.Close()
				break
			}
			if time.Since(warm) > time.Second*5 {
				panic(mode + " listener not ready")
			}
			time.Sleep(time.Millisecond * 5)
		}
		fmt.Printf("%s-listener-wait=%v\n", mode, time.Since(warm))
	}
}

type workload struct {
	mode                       string
	perWorker, size, originTCP int
	elapsed                    time.Duration
	err                        error
}

type batch struct {
	ready sync.WaitGroup
	start chan struct{}
	begin time.Time
}

func (w *workload) load(b *batch) {
	mode, clients, perWorker, size := w.mode, *parallel, w.perWorker, w.size
	var wg sync.WaitGroup
	lat := make([]time.Duration, clients*perWorker)
	var fail int64
	tr := &http.Transport{MaxIdleConns: clients, MaxIdleConnsPerHost: clients, DisableCompression: true}
	if mode == "forward" {
		u, err := url.Parse("http://" + addr(proxyPort))
		must(err)
		tr.Proxy = http.ProxyURL(u)
	}
	defer tr.CloseIdleConnections()
	hc := &http.Client{Transport: tr, Timeout: 6 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var first sync.Once
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			data := bytes.Repeat([]byte{byte(id + 1)}, size)
			out := make([]byte, size)
			var c net.Conn
			var err error
			<-b.start
			if mode == "udp" || mode == "tcp" || mode == "large" {
				nw := "tcp"
				po := tcpPort
				if mode == "udp" {
					nw = "udp"
					po = udpPort
				}
				c, err = net.DialTimeout(nw, addr(po), time.Second*4)
				if err != nil {
					atomic.AddInt64(&fail, int64(perWorker))
					return
				}
				defer c.Close()
			}
			for j := 0; j < perWorker; j++ {
				beg := time.Now()
				data[0] = byte(j)
				switch mode {
				case "connect", "socks":
					err = proxyEcho(mode, w.originTCP, data, out)
				case "http", "forward":
					u := "http://" + addr(httpPort) + "/page"
					if mode == "forward" {
						u = originHTTP + "/page"
					}
					req, _ := http.NewRequest("GET", u, nil)
					if mode == "http" {
						req.Host = "site-0.test"
					}
					res, e := hc.Do(req)
					err = e
					if err == nil {
						b, e := ioutil.ReadAll(res.Body)
						res.Body.Close()
						err = e
						if res.StatusCode != 200 || !bytes.Equal(b, httpPayload) {
							err = fmt.Errorf("bad response %d/%d", res.StatusCode, len(b))
						}
					}
				case "short":
					err = echoOne("tcp", tcpPort, data, 6*time.Second)
				default:
					err = roundtrip(c, data, out, 10*time.Second)
				}
				lat[id*perWorker+j] = time.Since(beg)
				if err != nil {
					atomic.AddInt64(&fail, 1)
					first.Do(func() { fmt.Println(mode, "error:", err, "at", id, j, time.Since(b.begin)) })
					if c != nil {
						atomic.AddInt64(&fail, int64(perWorker-j-1))
						return
					}
				}
			}
		}(i)
	}
	b.ready.Done()
	<-b.start
	wg.Wait()
	elapsed := time.Since(b.begin)
	w.elapsed = elapsed
	if failures := atomic.LoadInt64(&fail); failures != 0 {
		w.err = fmt.Errorf("%s: %d failed checks", mode, failures)
		return
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	directions := 2
	if mode == "http" || mode == "forward" {
		directions = 1
	}
	fmt.Printf("%-6s clients=%d n=%d bytes=%d errs=%d time=%.3fs rate=%.0f/s payload=%.1fMiB/s p50=%.2fms p95=%.2fms p99=%.2fms max=%.2fms\n", mode, clients, len(lat), size, atomic.LoadInt64(&fail), elapsed.Seconds(), float64(len(lat))/elapsed.Seconds(), float64(size*len(lat)*directions)/elapsed.Seconds()/1048576, float64(lat[len(lat)/2])/1e6, float64(lat[len(lat)*95/100])/1e6, float64(lat[len(lat)*99/100])/1e6, float64(lat[len(lat)-1])/1e6)
}

func runBatch(work []workload) {
	// Finish listener checks before starting any timed work. All modes
	// share a start time, then record completion independently of sorting.
	for i := range work {
		waitForListener(work[i].mode)
	}
	b := &batch{start: make(chan struct{})}
	b.ready.Add(len(work))
	var done sync.WaitGroup
	done.Add(len(work))
	for i := range work {
		go func(w *workload) {
			defer done.Done()
			w.load(b)
		}(&work[i])
	}
	b.ready.Wait()
	b.begin = time.Now()
	close(b.start)
	done.Wait()
	var elapsed time.Duration
	total := 0
	for _, w := range work {
		must(w.err)
		if w.elapsed > elapsed {
			elapsed = w.elapsed
		}
		total += *parallel * w.perWorker
	}
	if len(work) > 1 {
		fmt.Printf("mixed total-clients=%d n=%d time=%.3fs rate=%.0f/s\n", *parallel*len(work), total, elapsed.Seconds(), float64(total)/elapsed.Seconds())
	}
}

func main() {
	flag.Parse()
	if *npsFile == "" || *npcFile == "" || filepath.Base(*npsFile) == filepath.Base(*npcFile) {
		panic("supply distinct NPS and NPC binary names using -nps and -npc")
	}
	if *hostCount < 1 || *parallel < 1 || *scale < 1 || *rateLimit < 0 {
		panic("invalid load parameters")
	}
	if *transport != "tcp" && *transport != "kcp" {
		panic("expected -type=tcp or -type=kcp")
	}
	if *crypt && *compress {
		panic("run TLS and compression separately")
	}
	defer shutdown()
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(httpPayload) }))
	defer h.Close()
	l := echoListener()
	defer l.Close()
	udp, err := net.ListenPacket("udp4", addr(getPort("udp")))
	must(err)
	defer udp.Close()
	// Give the echo origin the same burst headroom for both binaries.
	_ = udp.(*net.UDPConn).SetReadBuffer(1 << 20)
	go func() {
		b := make([]byte, 2000)
		for {
			n, peer, err := udp.ReadFrom(b)
			if err != nil {
				return
			}
			udp.WriteTo(b[:n], peer)
		}
	}()
	originHTTP = h.URL
	newFixtures(l.Addr().String(), udp.LocalAddr().String(), h.Listener.Addr().String())
	fmt.Printf("udp-receiver=%s udp-origin=%v\n", addr(udpPort), udp.LocalAddr())
	if *restartServer {
		if len(procs) != 2 {
			panic("fixture process count")
		}
		server := procs[0]
		must(server.Process.Kill())
		server.Wait()
		procs = procs[1:]
		start(server.Path)
		now := time.Now()
		for {
			err := echoOne("tcp", tcpPort, []byte("reconnect"), 300*time.Millisecond)
			if err == nil {
				break
			}
			if time.Since(now) > 16*time.Second {
				panic("NPC reconnect did not complete")
			}
			time.Sleep(120 * time.Millisecond)
		}
		fmt.Printf("restart to next echo %v\n", time.Since(now))
	}
	var work []workload
	for _, v := range strings.Split(*test, ",") {
		w := workload{mode: v}
		switch v {
		case "short":
			w.perWorker, w.size = 16, 64
		case "socks", "connect":
			// Give each proxy its own origin, including when they run together.
			origin := echoListener()
			defer origin.Close()
			w.originTCP = origin.Addr().(*net.TCPAddr).Port
			w.perWorker, w.size = 16, 64
		case "tcp":
			w.perWorker, w.size = 128, 128
		case "udp":
			w.perWorker, w.size = 100, 128
		case "http", "forward":
			w.perWorker, w.size = 80, 512
		case "large":
			w.perWorker, w.size = 64, 16384
		default:
			panic("unknown test")
		}
		w.perWorker *= *scale
		if *mixed {
			work = append(work, w)
		} else {
			runBatch([]workload{w})
		}
	}
	if *mixed {
		runBatch(work)
	}
}
