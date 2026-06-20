package proxy

import (
	"encoding/json"
	"strings"

	"github.com/valyala/fasthttp"
)

var hopByHopHeaders = []string{
	"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
	"TE", "Trailers", "Transfer-Encoding", "Upgrade",
}

// StripPrefix removes the given prefix from path. Returns "/" when nothing remains.
func StripPrefix(path, prefix string) string {
	if prefix == "" || prefix == "/" {
		return path
	}
	stripped := strings.TrimPrefix(path, prefix)
	if stripped == "" {
		return "/"
	}
	if !strings.HasPrefix(stripped, "/") {
		return "/" + stripped
	}
	return stripped
}

// InjectHeaders sets each key/value pair on the request.
func InjectHeaders(req *fasthttp.Request, headers map[string]string) {
	for k, v := range headers {
		req.Header.Set(k, v)
	}
}

func RemoveHopByHopRequestHeaders(req *fasthttp.Request) {
	for _, h := range hopByHopHeaders {
		req.Header.Del(h)
	}
}

func RemoveHopByHopResponseHeaders(resp *fasthttp.Response) {
	for _, h := range hopByHopHeaders {
		resp.Header.Del(h)
	}
}

// RewriteModel replaces the "model" field in a JSON body using the provided alias map.
// Returns the (possibly modified) body and the resolved real model name.
// If the body is not JSON, the model field is absent, or no alias matches,
// the original body is returned unchanged.
func RewriteModel(body []byte, aliases map[string]string) (newBody []byte, realModel string) {
	if len(body) == 0 || len(aliases) == 0 {
		return body, ExtractModelField(body)
	}

	requested := ExtractModelField(body)
	if requested == "" {
		return body, ""
	}

	resolved, ok := aliases[requested]
	if !ok || resolved == requested {
		return body, requested
	}

	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return body, requested
	}
	obj["model"] = resolved

	rewritten, err := json.Marshal(obj)
	if err != nil {
		return body, requested
	}
	return rewritten, resolved
}

// ExtractModelField extracts the "model" string field from an OpenAI-compatible JSON body.
// Returns "" if the field is absent or the body is not valid JSON.
func ExtractModelField(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	var obj struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &obj); err != nil {
		return ""
	}
	return obj.Model
}

// InjectUpstreamAPIKey replaces the Authorization header on the request with
// a Bearer token using the provided service-level API key. The original
// client credential is stripped before this call via RemoveHopByHopRequestHeaders.
func InjectUpstreamAPIKey(req *fasthttp.Request, apiKey string) {
	if apiKey == "" {
		return
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
}

// ExtractUsage parses OpenAI-compatible usage fields from a JSON response body.
// Returns zeros if the response is not JSON or usage is absent.
func ExtractUsage(body []byte) (promptTokens, completionTokens int64) {
	if len(body) == 0 {
		return 0, 0
	}
	var resp struct {
		Usage struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return 0, 0
	}
	return resp.Usage.PromptTokens, resp.Usage.CompletionTokens
}
