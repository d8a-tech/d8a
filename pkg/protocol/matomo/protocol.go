package matomo

import (
	"bytes"
	"encoding/json"
	"errors"
	"iter"
	"net/url"
	"strings"

	"github.com/d8a-tech/d8a/pkg/columns"
	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/protocol"
	"github.com/d8a-tech/d8a/pkg/schema"
	"github.com/google/uuid"
	"github.com/valyala/fasthttp"
)

type matomoProtocol struct {
	extractor              protocol.PropertyIDExtractor
	psr                    properties.SettingsRegistry
	extraTrackingEndpoints []string
}

func (p *matomoProtocol) ID() string {
	return "matomo"
}

// RequestParams implements protocol.Protocol. Matomo has no event name
// parameter to rename and no custom event parameters.
func (p *matomoProtocol) RequestParams() protocol.RequestParams {
	return protocol.RequestParams{
		Fields: map[string]string{
			columns.CoreInterfaces.EventPageLocation.Field.Name: "url",
			columns.CoreInterfaces.EventPageTitle.Field.Name:    "action_name",
			columns.CoreInterfaces.EventPageReferrer.Field.Name: "urlref",
			columns.CoreInterfaces.EventUserID.Field.Name:       "uid",
		},
		ReadOnly: []string{"idsite", "_id", "rec", "_idn", "_idvc"},
	}
}

func (p *matomoProtocol) Hits(fhCtx *fasthttp.RequestCtx, request *hits.ParsedRequest) iter.Seq2[*hits.Hit, error] {
	return func(yield func(*hits.Hit, error) bool) {
		body := bytes.TrimSpace(request.Body)
		if len(body) > 0 && body[0] == '{' {
			var payload struct {
				Requests []string `json:"requests"`
			}
			if err := json.Unmarshal(body, &payload); err != nil {
				yield(nil, err)
				return
			}

			for _, requestLine := range payload.Requests {
				hit, err := p.hitFromBulkEntry(fhCtx, request, requestLine)
				if !yield(hit, err) || err != nil {
					return
				}
			}
			return
		}

		hit, err := createHitFromParams(p, request.QueryParams, request, fhCtx)
		yield(hit, err)
	}
}

func (p *matomoProtocol) hitFromBulkEntry(
	fhCtx *fasthttp.RequestCtx,
	request *hits.ParsedRequest,
	requestLine string,
) (*hits.Hit, error) {
	requestLine = strings.TrimSpace(requestLine)
	requestLine = strings.TrimPrefix(requestLine, "?")
	params, err := url.ParseQuery(requestLine)
	if err != nil {
		return nil, err
	}
	hit, err := createHitFromParams(p, params, request, fhCtx)
	if err != nil {
		return nil, err
	}
	// The full bulk body is kept in the raw log only.
	hit.Request.Body = []byte{}
	return hit, nil
}

func (p *matomoProtocol) Endpoints() []protocol.ProtocolEndpoint {
	paths := make([]string, 0, 1+len(p.extraTrackingEndpoints))
	paths = append(paths, "/matomo.php")
	paths = append(paths, p.extraTrackingEndpoints...)

	endpoints := make([]protocol.ProtocolEndpoint, 0, len(paths))
	for _, trackingPath := range uniqueTrackingEndpoints(paths) {
		endpoints = append(endpoints, protocol.ProtocolEndpoint{
			Methods: []string{fasthttp.MethodPost, fasthttp.MethodGet},
			Path:    trackingPath,
		})
	}

	return endpoints
}

func (p *matomoProtocol) Interfaces() any {
	return ProtocolInterfaces
}

func (p *matomoProtocol) Columns() schema.Columns {
	return schema.Columns{
		Event:              eventColumns(newEventPageLocationColumn(p.psr)),
		Session:            sessionColumns,
		SessionScopedEvent: sseColumns,
	}
}

type MatomoProtocolOption func(*matomoProtocol)

func WithExtraTrackingEndpoints(paths []string) MatomoProtocolOption {
	return func(p *matomoProtocol) {
		p.extraTrackingEndpoints = append([]string(nil), paths...)
	}
}

func NewMatomoProtocol(
	extractor protocol.PropertyIDExtractor,
	psr properties.SettingsRegistry,
	opts ...MatomoProtocolOption,
) protocol.Protocol {
	p := &matomoProtocol{extractor: extractor, psr: psr}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

func uniqueTrackingEndpoints(paths []string) []string {
	seen := make(map[string]struct{}, len(paths))
	unique := make([]string, 0, len(paths))
	for _, rawPath := range paths {
		path := normalizeTrackingEndpoint(rawPath)
		if path == "" {
			continue
		}
		if _, exists := seen[path]; exists {
			continue
		}
		seen[path] = struct{}{}
		unique = append(unique, path)
	}
	return unique
}

func normalizeTrackingEndpoint(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return ""
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return path
}

type fromIDSiteExtractor struct {
	psr properties.SettingsRegistry
}

func (e *fromIDSiteExtractor) PropertyID(ctx *protocol.RequestContext) (string, error) {
	idSite := ctx.Parsed.QueryParams.Get("idsite")
	if idSite == "" {
		return "", errors.New("missing idsite")
	}
	property, err := e.psr.GetByMeasurementID(idSite)
	if err != nil {
		return "", err
	}
	return property.PropertyID, nil
}

// NewFromIDSiteExtractor creates a PropertyIDExtractor that extracts
// property ID from the "idsite" query parameter using the property settings registry.
func NewFromIDSiteExtractor(psr properties.SettingsRegistry) protocol.PropertyIDExtractor {
	return &fromIDSiteExtractor{psr: psr}
}

func createHitFromParams(
	p *matomoProtocol,
	params url.Values,
	req *hits.ParsedRequest,
	fhCtx *fasthttp.RequestCtx,
) (*hits.Hit, error) {
	queryParams := url.Values{}
	for key, values := range params {
		for _, value := range values {
			queryParams.Add(key, value)
		}
	}

	requestCopy := req.Clone()
	requestCopy.QueryParams = queryParams

	ctx := &protocol.RequestContext{
		Parsed:   requestCopy,
		FastHttp: fhCtx,
	}

	propertyID, err := p.extractor.PropertyID(ctx)
	if err != nil {
		return nil, err
	}

	hit := hits.New()
	hit.ClientID = clientIDFromParams(queryParams)
	hit.AuthoritativeClientID = hit.ClientID
	hit.PropertyID = propertyID
	hit.EventName = deriveEventName(queryParams)

	userID := queryParams.Get("uid")
	if userID != "" {
		hit.UserID = &userID
	}

	hit.Request = requestCopy

	return hit, nil
}

func deriveEventName(params url.Values) string {
	if params.Get("idgoal") == "0" && params.Get("ec_id") != "" {
		return EcommerceOrderEventType
	}
	if params.Get("idgoal") != "" {
		return goalConversionEventType
	}
	if params.Get("ma_id") != "" && params.Get("ma_mt") == "video" {
		return videoPlayEventType
	}
	if params.Get("download") != "" {
		return DownloadEventType
	}
	if params.Get("link") != "" {
		return OutlinkEventType
	}
	if _, hasSearch := params["search"]; hasSearch {
		return SiteSearchEventType
	}
	if params.Get("c_i") != "" {
		return contentInteractionType
	}
	if params.Get("c_n") != "" {
		return contentImpressionType
	}
	if params.Get("e_c") != "" && params.Get("e_a") != "" {
		return customEventType
	}
	return protocol.PageViewEventType
}

func clientIDFromParams(params url.Values) hits.ClientID {
	if clientID := params.Get("_id"); clientID != "" {
		return hits.ClientID(clientID)
	}
	if clientID := params.Get("cid"); clientID != "" {
		return hits.ClientID(clientID)
	}
	return hits.ClientID(uuid.New().String())
}
