package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/d8a-tech/d8a/pkg/currency"
	"github.com/d8a-tech/d8a/pkg/encoding"
	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/protocol"
	"github.com/d8a-tech/d8a/pkg/protocol/ga4"
	"github.com/d8a-tech/d8a/pkg/protocol/matomo"
	"github.com/d8a-tech/d8a/pkg/receiver"
	"github.com/d8a-tech/d8a/pkg/worker"
	"github.com/google/uuid"
	"github.com/valyala/fasthttp"
)

const (
	protocolGA4    = "ga4"
	protocolMatomo = "matomo"
	chunkSpan      = 10 * time.Second
	benchHost      = "bench.example.com"
)

// virtualStart is when generated traffic begins. It is in the future, because the worker publishes
// wall-clock pings that would otherwise move its timing wheel past the generated hits.
var virtualStart = time.Date(2100, 1, 4, 9, 0, 0, 0, time.UTC)

// request is one generated tracking request with its virtual arrival time.
type request struct {
	at      time.Time
	ip      string
	path    string
	params  url.Values
	headers map[string]string
	body    string
}

func (r *request) uri() string { return r.path + "?" + r.params.Encode() }

// chunk is one queue task and the virtual time its hits end at.
type chunk struct {
	File string    `json:"file"`
	End  time.Time `json:"end"`
	Hits int       `json:"hits"`
}

var userAgents = []string{
	"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/%d.0.0.0 Safari/537.36",
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/%d.0.0.0 Safari/537.36",
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:%[1]d.0) Gecko/20100101 Firefox/%[1]d.0",
	"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) " +
		"Version/18.%d Safari/605.1.15",
	"Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) " +
		"Version/18.%d Mobile/15E148 Safari/604.1",
	"Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 (KHTML, like Gecko) " +
		"Chrome/%d.0.0.0 Mobile Safari/537.36",
	"Mozilla/5.0 (Linux; Android 14; SM-S921B) AppleWebKit/537.36 (KHTML, like Gecko) " +
		"SamsungBrowser/27.0 Chrome/%d.0.0.0 Mobile Safari/537.36",
	"Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html) Chrome/%d.0.0.0",
}

var pages = []string{"/", "/products", "/products/42", "/cart", "/checkout", "/blog/how-we-measure", "/pricing"}

// visitor holds what stays the same within one generated session.
type visitor struct {
	index    int
	clientID string
	userID   string
	ip       string
	agent    string
	campaign string
}

func newVisitor(rng *rand.Rand, index int) *visitor {
	v := &visitor{
		index:    index,
		clientID: fmt.Sprintf("%d.%d", 1_000_000_000+index, 1_700_000_000+rng.IntN(90_000_000)),
		// A distinct address each, so that calculated session stamps never join two visitors by chance.
		ip:    fmt.Sprintf("%d.%d.%d.%d", 20+index>>24, index>>16&255, index>>8&255, index&255),
		agent: fmt.Sprintf(userAgents[rng.IntN(len(userAgents))], 100+rng.IntN(40)),
	}
	if rng.Float64() < 0.15 {
		v.userID = fmt.Sprintf("user-%d", index)
	}
	if rng.Float64() < 0.3 {
		v.campaign = fmt.Sprintf("campaign-%d", rng.IntN(20))
	}
	return v
}

func (v *visitor) headers() map[string]string {
	return map[string]string{
		"User-Agent":         v.agent,
		"Accept":             "*/*",
		"Accept-Language":    "en-US,en;q=0.8",
		"Origin":             "https://shop.example.com",
		"Referer":            "https://shop.example.com/",
		"Sec-Ch-Ua-Mobile":   "?0",
		"Sec-Ch-Ua-Platform": `"Linux"`,
	}
}

func (v *visitor) pageURL(rng *rand.Rand) string {
	page := "https://shop.example.com" + pages[rng.IntN(len(pages))]
	if v.campaign != "" {
		page += "?utm_source=newsletter&utm_medium=email&utm_campaign=" + v.campaign + "&gclid=abc" + v.clientID
	}
	return page
}

// mixedTraffic generates sessions meant to reach many code paths: identifier conflicts, logins,
// campaign changes, e-commerce, batches of events and filtered traffic.
func mixedTraffic(proto string, sessions int, span time.Duration, seed uint64) []*request {
	rng := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec // reproducible, not secret
	out := make([]*request, 0, sessions*10)
	for i := range sessions {
		v := newVisitor(rng, i)
		if rng.Float64() < 0.02 {
			v.ip = fmt.Sprintf("10.%d.%d.%d", i>>16&255, i>>8&255, i&255) // dropped by the internal traffic filter
		}
		at := virtualStart.Add(time.Duration(rng.Float64() * float64(span)))
		count, gap := 1+int(rng.ExpFloat64()*9), 20*time.Second
		if rng.Float64() < 0.005 {
			count, gap = 150, 2*time.Second // over the split-by-max-events limit
		}
		for n := range min(count, 150) {
			switch {
			case n > 2 && rng.Float64() < 0.01:
				v.clientID += "7" // cookie loss: the session stamp still joins the visitor's hits
			case n > 2 && rng.Float64() < 0.02:
				v.campaign = fmt.Sprintf("campaign-%d", rng.IntN(20))
			}
			out = append(out, newRequest(rng, proto, v, n, at))
			at = at.Add(time.Duration(rng.ExpFloat64() * float64(gap)))
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].at.Before(out[j].at) })
	return out
}

// steadyTraffic starts sessions at a constant rate, each with the same length and number of hits.
func steadyTraffic(p *profile, seed uint64) []*request {
	rng := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec // reproducible, not secret
	var out []*request
	end := virtualStart.Add(p.span())
	for i := range int(p.SessionsPerSecond * p.span().Seconds()) {
		v := newVisitor(rng, i)
		start := virtualStart.Add(time.Duration(float64(i) / p.SessionsPerSecond * float64(time.Second)))
		for n := range p.HitsPerSession {
			at := start
			if p.HitsPerSession > 1 {
				at = start.Add(p.duration() * time.Duration(n) / time.Duration(p.HitsPerSession-1))
			}
			if at.Before(end) {
				out = append(out, newRequest(rng, protocolGA4, v, n, at))
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].at.Before(out[j].at) })
	return out
}

func newRequest(rng *rand.Rand, proto string, v *visitor, n int, at time.Time) *request {
	r := &request{at: at, ip: v.ip, headers: v.headers()}
	if proto == protocolMatomo {
		r.path = "/matomo.php"
		r.params, r.body = matomoHit(rng, v, n)
		return r
	}
	r.path = "/g/collect"
	r.params, r.body = ga4Hit(rng, v, n)
	return r
}

func ga4Hit(rng *rand.Rand, v *visitor, n int) (params url.Values, body string) {
	params = url.Values{
		"v": {"2"}, "tid": {"G-BENCH00001"}, "cid": {v.clientID}, "_p": {"1746817938582"},
		"gtm": {"45je5580h2v9219555710za200"}, "gcd": {"13l3l3l2l1l1"}, "npa": {"1"}, "dma": {"1"},
		"ul": {"en-us"}, "sr": {"1745x982"}, "uaa": {"x86"}, "uab": {"64"}, "uap": {"Linux"},
		"sid": {fmt.Sprint(1_746_817_858 + v.index)}, "sct": {"1"}, "seg": {"1"}, "_s": {fmt.Sprint(n + 1)},
		"dl": {v.pageURL(rng)}, "dr": {"https://www.google.com/"}, "dt": {"Food Shop"},
	}
	if v.userID != "" && n > 1 {
		params.Set("uid", v.userID)
	}
	kind := rng.Float64()
	switch {
	case n == 0 || kind < 0.45:
		params.Set("en", "page_view")
	case kind < 0.6:
		params.Set("en", "scroll")
		params.Set("epn.percent_scrolled", "90")
	case kind < 0.7:
		params.Set("en", "user_engagement")
		params.Set("_et", fmt.Sprint(rng.IntN(30_000)))
	case kind < 0.78:
		params.Set("en", "search")
		params.Set("ep.search_term", fmt.Sprintf("product %d", rng.IntN(100)))
	case kind < 0.85:
		params.Set("en", "purchase")
		params.Set("cu", "EUR")
		params.Set("ep.transaction_id", fmt.Sprintf("T%d-%d", v.index, n))
		params.Set("epn.value", fmt.Sprintf("%.2f", rng.Float64()*500))
		for item := 1; item <= 3; item++ {
			params.Set(fmt.Sprintf("pr%d", item), fmt.Sprintf(
				"idSKU_%d~nmItem %d~brAcme~caFood~pr%.2f~qt%d", item, item, rng.Float64()*100, 1+rng.IntN(3)))
		}
	case kind < 0.95:
		params.Set("en", "click")
		params.Set("ep.link_url", "https://partner.example.org/offer")
		params.Set("ep.outbound", "true")
	default:
		return params, "en=add_to_cart&cu=EUR&epn.value=12.5&pr1=idSKU_1~nmItem 1~pr12.5~qt1\n" +
			"en=view_item&ep.content_group=product\nen=user_engagement&_et=1200"
	}
	return params, ""
}

func matomoHit(rng *rand.Rand, v *visitor, n int) (params url.Values, body string) {
	params = url.Values{
		"idsite": {"1"}, "rec": {"1"}, "apiv": {"1"}, "_id": {fmt.Sprintf("%016x", v.index+1)},
		"rand": {fmt.Sprint(rng.IntN(1_000_000))}, "url": {v.pageURL(rng)}, "action_name": {"Food Shop"},
		"urlref": {"https://www.google.com/"}, "res": {"1745x982"}, "lang": {"en-us"}, "pv_id": {"aB3dE6"},
		"dimension1": {"member"}, "_cvar": {`{"1":["plan","pro"]}`},
	}
	if v.userID != "" && n > 1 {
		params.Set("uid", v.userID)
	}
	kind := rng.Float64()
	switch {
	case n == 0 || kind < 0.5:
	case kind < 0.65:
		params.Set("e_c", "Videos")
		params.Set("e_a", "play")
		params.Set("e_n", "Intro")
		params.Set("e_v", "3.5")
	case kind < 0.75:
		params.Set("search", fmt.Sprintf("product %d", rng.IntN(100)))
		params.Set("search_count", "12")
	case kind < 0.85:
		params.Set("idgoal", "0")
		params.Set("ec_id", fmt.Sprintf("T%d-%d", v.index, n))
		params.Set("revenue", "118.5")
		params.Set("ec_items", `[["SKU1","Item 1",["Food"],12.5,2],["SKU2","Item 2",["Food"],93.5,1]]`)
	case kind < 0.95:
		params.Set("link", "https://partner.example.org/offer")
	default:
		entry := "?" + params.Encode()
		return url.Values{}, fmt.Sprintf(`{"requests":[%q,%q]}`, entry, entry+"&ping=1")
	}
	return params, ""
}

func benchProtocol(id string) protocol.Protocol {
	settings := properties.NewStaticSettingsRegistry(nil, properties.WithDefaultConfig(&properties.Settings{
		ProtocolID: id, PropertyID: "default", PropertyName: "Benchmark",
	}))
	if id == protocolMatomo {
		return matomo.NewMatomoProtocol(matomo.NewFromIDSiteExtractor(settings), settings)
	}
	return ga4.NewGA4Protocol(currency.NewDummyConverter(1), settings)
}

// parse turns a request into hits the way the receiver does, but at the request's virtual time.
func (r *request) parse(p protocol.Protocol) ([]*hits.Hit, error) {
	headers := http.Header{}
	for key, value := range r.headers {
		headers.Set(key, value)
	}
	parsed := &hits.ParsedRequest{
		IP: r.ip, Method: fasthttp.MethodPost, Host: benchHost, Path: r.path, ServerReceivedTime: r.at,
		QueryParams: r.params, Headers: headers, Body: []byte(r.body),
	}
	var out []*hits.Hit
	for hit, err := range p.Hits(&fasthttp.RequestCtx{}, parsed) {
		if err != nil {
			return nil, fmt.Errorf("generated request is invalid: %w", err)
		}
		hit.Metadata[receiver.HitProtocolMetadataKey] = p.ID()
		out = append(out, hit)
	}
	return out, nil
}

// writeQueue stores the requests in dir as queue tasks, one per chunkSpan of virtual time.
func writeQueue(dir, proto string, requests []*request, seed uint64) ([]chunk, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	uuid.SetRand(&seededReader{rng: rand.New(rand.NewPCG(seed, 1))}) //nolint:gosec // reproducible hit IDs
	defer uuid.SetRand(nil)
	p := benchProtocol(proto)
	var chunks []chunk
	var pending []*hits.Hit
	end := virtualStart.Add(chunkSpan)
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		file := fmt.Sprintf("%d.task", len(chunks)+1)
		if err := writeTask(filepath.Join(dir, file), pending); err != nil {
			return err
		}
		chunks = append(chunks, chunk{File: file, End: end, Hits: len(pending)})
		pending = nil
		return nil
	}
	for _, r := range requests {
		for !r.at.Before(end) {
			if err := flush(); err != nil {
				return nil, err
			}
			end = end.Add(chunkSpan)
		}
		parsed, err := r.parse(p)
		if err != nil {
			return nil, err
		}
		pending = append(pending, parsed...)
	}
	if err := flush(); err != nil {
		return nil, err
	}
	if len(chunks) == 0 {
		return nil, errors.New("the workload has no hits")
	}
	return chunks, nil
}

func writeTask(path string, batch []*hits.Hit) error {
	data, err := worker.SerializeTaskData(encoding.GzipJSONEncoder, hits.HitProcessingTask{Hits: batch})
	if err != nil {
		return err
	}
	task, err := worker.NewBinaryMessageFormat().Serialize(
		worker.NewTask(hits.HitProcessingTaskName, map[string]string{}, data))
	if err != nil {
		return err
	}
	return os.WriteFile(path, task, 0o600)
}

type seededReader struct{ rng *rand.Rand }

func (s *seededReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(s.rng.Uint32()) //nolint:gosec // truncation intended
	}
	return len(p), nil
}

// rawHTTP renders the request for the receiver benchmark.
func (r *request) rawHTTP() []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "POST %s HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\n", r.uri(), benchHost, len(r.body))
	keys := make([]string, 0, len(r.headers))
	for key := range r.headers {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		fmt.Fprintf(&b, "%s: %s\r\n", key, r.headers[key])
	}
	_, _ = io.Copy(&b, strings.NewReader("\r\n"+r.body))
	return b.Bytes()
}
