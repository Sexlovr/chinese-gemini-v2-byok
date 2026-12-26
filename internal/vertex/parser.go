// Package vertex — parser.go
//
// Upstream envelope processing recovered from the original binary.
//
// The anonymous batchGraphql endpoint wraps stream chunks as:
//
//	{"results":[{"data":{"ui":{"streamGenerateContentAnonymous":[chunk…]}}}]}
//
// The binary's processStreamingObject (@0x1348560, string refs "ui" +
// "streamGenerateContentAnonymous" + "candidates" + "usageMetadata" +
// "modelVersion" + "responseId" + "promptFeedback") unwraps that nesting
// before emitting chunks. The restored scanStream read data.candidates
// directly and silently dropped everything nested under data.ui — the root
// cause of "partially streaming" responses.
//
// This file provides ParseUpstreamData, the Go equivalent of the Python
// reference (src/api/vertex_client.py:_process_streaming_object).
package vertex

import (
	"encoding/json"
	"fmt"
)

// UpstreamEnvelope is one outer JSON object of a batchGraphql response.
type UpstreamEnvelope struct {
	Results []struct {
		Data   map[string]any `json:"data"`
		Errors []any          `json:"errors"`
	} `json:"results"`
}

// ParseUpstreamEnvelope decodes one complete JSON object from the stream.
func ParseUpstreamEnvelope(objStr string) (*UpstreamEnvelope, error) {
	var env UpstreamEnvelope
	if err := json.Unmarshal([]byte(objStr), &env); err != nil {
		return nil, err
	}
	return &env, nil
}

// UpstreamChunk is a normalized downstream chunk: candidates plus the
// top-level metadata fields the binary forwards (extractChunk @0x1349080).
type UpstreamChunk struct {
	Candidates    []any
	UsageMetadata map[string]any
	ModelVersion  string
	ResponseID    string
	PromptFeedback map[string]any
	CreateTime    string
}

// ParseUpstreamData expands every result entry of an envelope into
// normalized chunks. Entries nested under data.ui.streamGenerateContentAnonymous
// (the standard streaming shape) are unwrapped; direct data.candidates
// entries (non-stream shape) pass through unchanged. Placeholder empty
// wrappers are skipped.
//
// An envelope containing both an `errors` entry AND a `data` chunk is
// observed in the wild (Google returns verify-fail alongside an empty or
// partial data block). The previous implementation returned (nil, err) on
// the first errors entry, discarding every successfully decoded chunk.
// Callers now get BOTH: every decodable chunk AND any error that appeared
// in the same envelope, so a partial completion survives a late verify-fail.
func ParseUpstreamData(env *UpstreamEnvelope) ([]UpstreamChunk, error) {
	var chunks []UpstreamChunk
	var firstErr error
	for _, res := range env.Results {
		if len(res.Errors) > 0 && firstErr == nil {
			b, _ := json.Marshal(res.Errors)
			firstErr = fmt.Errorf("upstream execution errors: %s", string(b))
		}
		if res.Data == nil {
			continue
		}

		// Unwrap ui.streamGenerateContentAnonymous — can be a list of
		// chunks or a single chunk object.
		if ui, ok := res.Data["ui"].(map[string]any); ok {
			if inner, ok := ui["streamGenerateContentAnonymous"]; ok {
				switch innerVal := inner.(type) {
				case []any:
					for _, item := range innerVal {
						itemMap, ok := item.(map[string]any)
						if !ok {
							continue
						}
						if c, ok := chunkFromData(itemMap); ok {
							chunks = append(chunks, c)
						}
					}
					continue
				case map[string]any:
					if c, ok := chunkFromData(innerVal); ok {
						chunks = append(chunks, c)
					}
					continue
				default:
					// Empty placeholder ([] arrives as nil after decode).
					continue
				}
			}
		}

		// Direct shape: data.candidates / data.usageMetadata / ...
		if c, ok := chunkFromData(res.Data); ok {
			chunks = append(chunks, c)
		}
	}
	return chunks, firstErr
}

func chunkFromData(data map[string]any) (UpstreamChunk, bool) {
	var c UpstreamChunk
	candidates, hasCand := data["candidates"].([]any)
	if hasCand && len(candidates) > 0 {
		c.Candidates = candidates
	}
	c.UsageMetadata, _ = data["usageMetadata"].(map[string]any)
	c.ModelVersion, _ = data["modelVersion"].(string)
	c.ResponseID, _ = data["responseId"].(string)
	c.PromptFeedback, _ = data["promptFeedback"].(map[string]any)
	c.CreateTime, _ = data["createTime"].(string)

	if !hasCand && c.UsageMetadata == nil && c.PromptFeedback == nil &&
		c.ModelVersion == "" && c.ResponseID == "" && c.CreateTime == "" {
		return c, false
	}
	return c, true
}

// toDownstreamMap converts an UpstreamChunk into the map shape the rest of
// the pipeline consumes (matching Gemini GenerateContentResponse fields).
func (c UpstreamChunk) toDownstreamMap() map[string]any {
	m := map[string]any{}
	if c.Candidates != nil {
		m["candidates"] = c.Candidates
	}
	if c.UsageMetadata != nil {
		m["usageMetadata"] = c.UsageMetadata
	}
	if c.ModelVersion != "" {
		m["modelVersion"] = c.ModelVersion
	}
	if c.ResponseID != "" {
		m["responseId"] = c.ResponseID
	}
	if c.PromptFeedback != nil {
		m["promptFeedback"] = c.PromptFeedback
	}
	if c.CreateTime != "" {
		m["createTime"] = c.CreateTime
	}
	return m
}
