package demo

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestEngineDispatchAndCLIDemo(t *testing.T) {
	eng := NewEngine()

	rawOut := eng.DispatchJSON(`{"protocol":"TCP","encoding":"utf8","payload":"jmjlabs-echo"}`)
	var resp Response
	if err := json.Unmarshal([]byte(rawOut), &resp); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !resp.Accepted || resp.EchoedUTF8 != "jmjlabs-echo" {
		t.Fatalf("unexpected TCP echo response: %+v", resp)
	}

	capResp := eng.Execute(Request{
		Protocol:        "TCP",
		Encoding:        "utf8",
		Payload:         "0123456789ABCDEF",
		MaxSessionBytes: 6,
	})
	if capResp.EchoedUTF8 != "012345" {
		t.Fatalf("expected 6-byte capped payload, got %q", capResp.EchoedUTF8)
	}

	udpResp := eng.Execute(Request{
		Protocol: "UDP",
		Encoding: "hex",
		Payload:  "00ff42",
	})
	if udpResp.EchoedHex != "00ff42" {
		t.Fatalf("expected hex 00ff42, got %q", udpResp.EchoedHex)
	}

	var buf bytes.Buffer
	if err := RunCLI(&buf); err != nil {
		t.Fatalf("RunCLI: %v", err)
	}
	if !strings.Contains(buf.String(), "Final Telemetry:") {
		t.Fatalf("expected telemetry summary in CLI demo output")
	}
}
