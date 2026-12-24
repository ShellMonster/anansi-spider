package main

import (
	"bytes"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"uuid"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// decodeRequestLine decodes one JSONL line containing either a versioned
// anansi.WireEnvelope, an anansi.DeadLetterRecord, or a raw anansi.Request.
func decodeRequestLine(raw []byte) (*anansi.Request, string, error) {
	var probe struct {
		Version int            `json:"v"`
		Payload jsontext.Value `json:"p"`
		Request jsontext.Value `json:"request"`
		URL     string         `json:"url"`
	}
	if err := json.Unmarshal(raw, &probe, anansi.JSONUnmarshalOptions()); err != nil {
		return nil, "", fmt.Errorf("malformed JSON: %w", err)
	}

	if probe.Version != 0 && len(probe.Payload) > 0 {
		if rec, err := anansi.UnmarshalWire[anansi.DeadLetterRecord](raw); err == nil && rec.Request != nil {
			return rec.Request, rec.Spider, nil
		}
		req, err := anansi.UnmarshalWire[*anansi.Request](raw)
		if err != nil {
			return nil, "", fmt.Errorf("decode WireEnvelope: %w", err)
		}
		if req == nil {
			return nil, "", errors.New("WireEnvelope payload decoded to nil request")
		}
		return req, "", nil
	}

	if len(probe.Request) > 0 && !bytes.Equal(bytes.TrimSpace(probe.Request), []byte("null")) {
		var rec anansi.DeadLetterRecord
		if err := json.Unmarshal(raw, &rec, anansi.JSONUnmarshalOptions()); err != nil {
			return nil, "", fmt.Errorf("decode DeadLetterRecord: %w", err)
		}
		if rec.Request == nil {
			return nil, "", errors.New("DeadLetterRecord has nil request")
		}
		return rec.Request, rec.Spider, nil
	}

	if probe.URL != "" {
		var req anansi.Request
		if err := json.Unmarshal(raw, &req, anansi.JSONUnmarshalOptions()); err != nil {
			return nil, "", fmt.Errorf("decode Request: %w", err)
		}
		return &req, "", nil
	}

	return nil, "", errors.New("JSON object is neither WireEnvelope, DeadLetterRecord, nor Request")
}

func validateAndNormalizeRequest(req *anansi.Request, resetID bool) (string, error) {
	if req == nil {
		return "", errors.New("nil request")
	}
	rawURL := strings.TrimSpace(req.URL)
	if rawURL == "" {
		return "", errors.New("empty request URL")
	}
	if _, err := anansi.ValidateHTTPURL(rawURL); err != nil {
		return "", fmt.Errorf("URL %q: %w", anansi.RedactURL(rawURL), err)
	}
	req.URL = rawURL
	if strings.TrimSpace(req.Method) == "" {
		req.Method = http.MethodGet
	}
	if resetID || strings.TrimSpace(req.ID) == "" {
		req.ID = uuid.NewV7().String()
	}
	fp, err := req.Fingerprint()
	if err != nil {
		return "", fmt.Errorf("fingerprint request: %w", err)
	}
	return fp, nil
}
