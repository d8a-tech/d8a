// Package protocol defines the interface for different tracking protocol implementations.
package protocol

import (
	"io"
	"iter"
	"net/http"
	"net/url"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/schema"
	"github.com/valyala/fasthttp"
)

// Request contains all information about an incoming tracking request.
type Request struct {
	Method      []byte
	Host        []byte
	Path        []byte
	QueryParams url.Values
	Headers     http.Header
	Body        io.Reader
}

// ProtocolEndpoint describes a web endpoint that is used by a protocol.
type ProtocolEndpoint struct {
	Methods []string
	Path    string
	// Normal endpoints are hit-creating ones, Custom endpoints are called directly
	// and may serve different purposes.
	IsCustom      bool
	CustomHandler func(*fasthttp.RequestCtx)
}

// RequestContext wraps both the fasthttp request context and parsed request.
type RequestContext struct {
	FastHttp *fasthttp.RequestCtx
	Parsed   *hits.ParsedRequest
}

// PropertyIDExtractor extracts a property ID from a parsed request.
type PropertyIDExtractor interface {
	PropertyID(*RequestContext) (string, error)
}

// Protocol defines the interface for different tracking protocol implementations.
type Protocol interface {
	ID() string
	Columns() schema.Columns
	Interfaces() any
	Endpoints() []ProtocolEndpoint
	// Hits yields the hits of a request, building each one only when requested.
	// Consumers stop at the first error; implementations stop after yielding an
	// error or when yield returns false.
	Hits(*fasthttp.RequestCtx, *hits.ParsedRequest) iter.Seq2[*hits.Hit, error]
	// RequestParams describes the protocol's requests for early event transformations.
	RequestParams() RequestParams
}

// RequestParams tells tools that rewrite tracking requests (early event transformations)
// where a protocol keeps event data. The zero value makes a protocol read-only for them.
type RequestParams struct {
	// Fields maps core event fields (name, page_location, page_title, page_referrer,
	// user_id) to the query parameter that stores them.
	Fields map[string]string
	// TextParamPrefix and NumberParamPrefix prefix custom event parameters ("ep.", "epn.");
	// empty when the protocol has none.
	TextParamPrefix, NumberParamPrefix string
	// ReadOnly lists query parameters that identify the hit or drive protocol plumbing.
	ReadOnly []string
}
