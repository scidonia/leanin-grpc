package peers

import (
	"io"
	"strconv"
	"strings"
	"time"
)

// DefaultRawScripts returns the built-in standalone scripts keyed by path:
//
//	/script/early           send response HEADERS and DATA before request END_STREAM
//	/script/withhold-credit withhold receive credit for x-credit-release-ms (default 100)
//	/script/trailers-only   single response HEADERS block with END_STREAM, no DATA
//	/script/reset           RST_STREAM (x-reset-code, default 2), optional GOAWAY (x-goaway-code)
//	/script/echo            echo request DATA chunks and finish with trailers
func DefaultRawScripts() map[string]RawScriptFunc {
	return map[string]RawScriptFunc{
		"/script/early":           scriptEarly,
		"/script/withhold-credit": scriptWithholdCredit,
		"/script/trailers-only":   scriptTrailersOnly,
		"/script/reset":           scriptReset,
		"/script/echo":            scriptEcho,
	}
}

// BuiltinRawScript returns the named built-in script and whether it exists.
func BuiltinRawScript(path string) (RawScriptFunc, bool) {
	h, ok := DefaultRawScripts()[path]
	return h, ok
}

func rawHeaderValue(headers []RawHeader, name string) (string, bool) {
	for _, f := range headers {
		if strings.EqualFold(f.Name, name) {
			return f.Value, true
		}
	}
	return "", false
}

func rawHeaderUint32(headers []RawHeader, name string, def uint32) uint32 {
	v, ok := rawHeaderValue(headers, name)
	if !ok {
		return def
	}
	n, err := strconv.ParseUint(strings.TrimSpace(v), 10, 32)
	if err != nil {
		return def
	}
	return uint32(n)
}

func scriptEcho(s *RawStream) error {
	if err := s.SendHeaders([]RawHeader{
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "text/plain"},
	}); err != nil {
		return err
	}
	for {
		ev, err := s.NextEvent(s.Context())
		if err != nil {
			if err == io.EOF || s.Context().Err() != nil {
				break
			}
			return err
		}
		switch ev.Type {
		case RawEventData:
			if err := s.SendData(ev.Data); err != nil {
				return err
			}
		case RawEventEndStream:
			return s.SendTrailers([]RawHeader{{Name: "x-script", Value: "echo"}})
		case RawEventReset:
			return nil
		}
	}
	if s.Context().Err() != nil {
		return nil
	}
	return s.SendTrailers([]RawHeader{{Name: "x-script", Value: "echo"}})
}

func scriptEarly(s *RawStream) error {
	payload := "early"
	if v, ok := rawHeaderValue(s.Headers(), "x-early-data"); ok {
		payload = v
	}
	if err := s.SendHeaders([]RawHeader{
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "text/plain"},
	}); err != nil {
		return err
	}
	if err := s.SendData([]byte(payload)); err != nil {
		return err
	}
	for {
		ev, err := s.NextEvent(s.Context())
		if err != nil {
			if err == io.EOF || s.Context().Err() != nil {
				break
			}
			return err
		}
		switch ev.Type {
		case RawEventEndStream:
			return s.SendTrailers([]RawHeader{{Name: "x-script", Value: "early"}})
		case RawEventReset:
			return nil
		}
	}
	if s.Context().Err() != nil {
		return nil
	}
	return s.SendTrailers([]RawHeader{{Name: "x-script", Value: "early"}})
}

func scriptTrailersOnly(s *RawStream) error {
	return s.SendTrailers([]RawHeader{
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "text/plain"},
		{Name: "x-script", Value: "trailers-only"},
	})
}

func scriptReset(s *RawStream) error {
	code := rawHeaderUint32(s.Headers(), "x-reset-code", 2)
	goawayCode, hasGoAway := rawHeaderValue(s.Headers(), "x-goaway-code")
	if err := s.ResetStream(code); err != nil {
		return err
	}
	if hasGoAway {
		n, err := strconv.ParseUint(strings.TrimSpace(goawayCode), 10, 32)
		if err != nil {
			n = 0
		}
		return s.SendGoAway(s.ID(), uint32(n))
	}
	return nil
}

func scriptWithholdCredit(s *RawStream) error {
	releaseMs := rawHeaderUint32(s.Headers(), "x-credit-release-ms", 100)
	releaseAt := time.Now().Add(time.Duration(releaseMs) * time.Millisecond)
	if err := s.SendHeaders([]RawHeader{
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "text/plain"},
	}); err != nil {
		return err
	}
	released := false
	var withheld uint32
	release := func() error {
		if withheld == 0 {
			return nil
		}
		n := withheld
		withheld = 0
		if err := s.SendWindowUpdate(n); err != nil {
			return err
		}
		return s.SendConnectionWindowUpdate(n)
	}
	for {
		ev, err := s.NextEvent(s.Context())
		if err != nil {
			if err == io.EOF || s.Context().Err() != nil {
				return nil
			}
			return err
		}
		switch ev.Type {
		case RawEventData:
			withheld += uint32(len(ev.Data))
			if !released {
				if wait := time.Until(releaseAt); wait > 0 {
					timer := time.NewTimer(wait)
					select {
					case <-timer.C:
					case <-s.Context().Done():
						timer.Stop()
						return nil
					}
				}
				released = true
				if err := release(); err != nil {
					return err
				}
			} else if err := release(); err != nil {
				return err
			}
		case RawEventEndStream:
			if err := release(); err != nil {
				return err
			}
			return s.SendTrailers([]RawHeader{{Name: "x-script", Value: "withhold-credit"}})
		case RawEventReset:
			return nil
		}
	}
}
