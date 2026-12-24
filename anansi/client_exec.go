package anansi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

func (c *Client) planWithPacing(ctx context.Context, req *Request, overrideProxy *ProxyEndpoint) (EgressPlan, error) {
	if c.planner == nil {
		return EgressPlan{Decision: PaceDecision{Allowed: true}}, nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return EgressPlan{}, err
		}
		var (
			plan EgressPlan
			err  error
		)
		if overrideProxy != nil {
			plan, err = c.planner.PlanWithProxy(ctx, req, overrideProxy)
		} else {
			plan, err = c.planner.Plan(ctx, req)
		}
		if err != nil {
			return EgressPlan{}, err
		}
		if plan.Decision.Allowed {
			// Sleep BEFORE acquiring concurrency slot (Invariant 1).
			if plan.Decision.Wait > 0 {
				if !sleepCtx(ctx, plan.Decision.Wait) {
					return EgressPlan{}, ctx.Err()
				}
			}
			return plan, nil
		}
		wait := plan.Decision.Wait
		if wait <= 0 {
			wait = 10 * time.Millisecond
		}
		if !sleepCtx(ctx, wait) {
			return EgressPlan{}, ctx.Err()
		}
	}
}

func (c *Client) acquireSlotWithWait(ctx context.Context, plan EgressPlan, ttl time.Duration) (func(context.Context) error, error) {
	pollWait := minSlotPollInterval
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		release, err := c.planner.AcquireSlot(ctx, plan, ttl)
		if err == nil {
			return release, nil
		}
		var satErr *EgressSaturatedError
		if !errors.As(err, &satErr) {
			return nil, err
		}
		// AcquireSlot returns the remaining lease TTL as RetryAfter, which is a
		// crash-recovery upper bound rather than actual download duration. Cap
		// polling sleep so waiters acquire the slot promptly once released.
		wait := pollWait
		if satErr.RetryAfter > 0 && satErr.RetryAfter < wait {
			wait = satErr.RetryAfter
		}
		if !sleepCtx(ctx, wait) {
			return nil, ctx.Err()
		}
		if pollWait < maxSlotPollInterval {
			pollWait = min(pollWait*2, maxSlotPollInterval)
		}
	}
}

func (c *Client) executeAttempt(
	outerCtx context.Context,
	req *Request,
	plan EgressPlan,
	overrideProxy *ProxyEndpoint,
	attemptNum int,
) (*Response, context.CancelFunc, error) {
	attempt := &Attempt{
		Request:    req.CloneForAttempt(),
		Proxy:      plan.Proxy,
		TargetIP:   plan.TargetIP,
		AttemptNum: attemptNum,
	}
	if overrideProxy != nil {
		cp := *overrideProxy
		attempt.Proxy = &cp
	}

	var release func(context.Context) error
	released := false
	releaseSlot := func() {
		if release == nil || released {
			return
		}
		released = true
		relCtx, relCancel := context.WithTimeout(context.WithoutCancel(outerCtx), 5*time.Second)
		_ = release(relCtx)
		relCancel()
	}

	if c.planner != nil && len(plan.Constraints) > 0 {
		slotTTL := req.Timeout + 5*time.Second
		if slotTTL < defaultSlotTTL {
			slotTTL = defaultSlotTTL
		}
		var slotErr error
		// Acquire slot under outerCtx so waiting for concurrency capacity does
		// not eat into the per-attempt download timeout budget (F-11).
		release, slotErr = c.acquireSlotWithWait(outerCtx, plan, slotTTL)
		if slotErr != nil {
			return nil, nil, slotErr
		}
		// Safety net if downloadFn panics; normal path releases immediately below.
		defer releaseSlot()
	}

	attemptCtx := outerCtx
	var attemptCancel context.CancelFunc
	if req.Timeout > 0 {
		attemptCtx, attemptCancel = context.WithTimeout(outerCtx, req.Timeout)
	}

	start := time.Now()
	resp, dlErr := c.downloadFn(attemptCtx, attempt)
	latency := time.Since(start)

	// INVARIANT 1: release concurrency slot immediately after Download exits.
	releaseSlot()

	if c.planner != nil && !isNonEgressPoisonError(dlErr) {
		host, _ := extractHostPath(req.URL)
		statusCode := 0
		if resp != nil {
			statusCode = resp.StatusCode
		}
		retryAfter, _ := ResolveRetryAfter(resp, dlErr, time.Now())
		sb, isSB := IsSoftBlock(dlErr)
		if isSB && sb.Cooldown > retryAfter {
			retryAfter = sb.Cooldown
		}
		if statusCode == 0 && isSB && sb.StatusCode > 0 {
			statusCode = sb.StatusCode
		}
		obsPlan := plan
		if overrideProxy != nil {
			obsPlan.Proxy = nil
		}
		obsCtx, obsCancel := context.WithTimeout(context.WithoutCancel(outerCtx), 5*time.Second)
		_ = c.planner.ObserveOutcome(obsCtx, obsPlan, EgressOutcome{
			Host:       host,
			StatusCode: statusCode,
			Latency:    latency,
			RetryAfter: retryAfter,
			SoftBlock:  isSB,
			Err:        dlErr,
		})
		obsCancel()
	}

	return resp, attemptCancel, dlErr
}

func (c *Client) shouldRetryError(outerCtx context.Context, err error) bool {
	if err == nil || outerCtx.Err() != nil {
		return false
	}
	if IsNonFallbackError(err) && !errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return true
}

func shouldRetryStatus(resp *Response) bool {
	if resp == nil {
		return false
	}
	return resp.StatusCode == http.StatusTooManyRequests ||
		resp.StatusCode == http.StatusServiceUnavailable
}

func (c *Client) retryDelay(attemptNum int, resp *Response, err error) time.Duration {
	if ra, ok := ResolveRetryAfter(resp, err, time.Now()); ok {
		return ra
	}
	return ExponentialBackoff(c.retryBackoff, maxClientRetryBackoff, max(attemptNum-1, 0))
}

type cancelOnCloseReadCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
	once   sync.Once
	err    error
}

func (c *cancelOnCloseReadCloser) Close() error {
	c.once.Do(func() {
		if c.ReadCloser != nil {
			c.err = c.ReadCloser.Close()
		}
		if c.cancel != nil {
			c.cancel()
		}
	})
	return c.err
}

type clientRoundTripper struct {
	client *Client
}

func (rt *clientRoundTripper) RoundTrip(httpReq *http.Request) (*http.Response, error) {
	if httpReq != nil && httpReq.Body != nil {
		defer httpReq.Body.Close()
	}
	if rt == nil || rt.client == nil {
		return nil, errors.New("anansi: client is nil")
	}
	if httpReq == nil || httpReq.URL == nil {
		return nil, errors.New("anansi: round-trip request or URL is nil")
	}

	var body []byte
	if httpReq.Body != nil && httpReq.Body != http.NoBody {
		maxBytes := rt.client.maxRequestBodyBytes
		if maxBytes <= 0 {
			maxBytes = defaultClientMaxRequestBodyBytes
		} else if maxBytes > math.MaxInt64-1 {
			maxBytes = math.MaxInt64 - 1
		}
		limited := io.LimitReader(httpReq.Body, maxBytes+1)
		var err error
		body, err = io.ReadAll(limited)
		if err != nil {
			return nil, fmt.Errorf("anansi: read round-trip request body: %w", err)
		}
		if int64(len(body)) > maxBytes {
			return nil, &BodyTooLargeError{Limit: maxBytes, URL: httpReq.URL.String()}
		}
	}

	headers := httpReq.Header.Clone()
	if httpReq.Host != "" && headers.Get("Host") == "" {
		if headers == nil {
			headers = make(http.Header)
		}
		headers.Set("Host", httpReq.Host)
	}

	req := NewRequest(
		httpReq.URL.String(),
		WithMethod(httpReq.Method),
		WithHeaders(headers),
		WithBody(body),
		WithFilterRepeat(false),
	)

	resp, err := rt.client.Do(httpReq.Context(), req)
	if err != nil {
		return nil, err
	}

	respHeaders := make(http.Header)
	if resp.Headers != nil {
		respHeaders = resp.Headers.Clone()
	}

	var respBody io.ReadCloser
	contentLength := int64(-1)
	if resp.BodyStream != nil {
		respBody = resp.BodyStream
		if cl := strings.TrimSpace(respHeaders.Get("Content-Length")); cl != "" {
			if n, parseErr := strconv.ParseInt(cl, 10, 64); parseErr == nil && n >= 0 {
				contentLength = n
			}
		}
	} else {
		respBody = io.NopCloser(bytes.NewReader(resp.Body))
		contentLength = int64(len(resp.Body))
	}

	return &http.Response{
		Status:        fmt.Sprintf("%d %s", resp.StatusCode, http.StatusText(resp.StatusCode)),
		StatusCode:    resp.StatusCode,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        respHeaders,
		Body:          respBody,
		ContentLength: contentLength,
		Request:       httpReq,
	}, nil
}
