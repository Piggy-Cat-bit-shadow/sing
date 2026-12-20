package domain_test

import (
	"bytes"
	"encoding/binary"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/sagernet/sing/common/domain"
	"github.com/sagernet/sing/common/varbin"
)

type r21SuccinctSetData struct {
	Reserved    uint8
	Leaves      []uint64
	LabelBitmap []uint64
	Labels      []byte
}

// TestAuditMatcherInvalidUTF8DoesNotPanic pins the input boundary: a domain string
// with an invalid UTF-8 byte used to make reverseDomain encode U+FFFD into a
// fixed-size buffer, panicking with index out of range. Wire formats such as SOCKS
// domains, SNI and rule-set labels can carry such bytes.
func TestAuditMatcherInvalidUTF8DoesNotPanic(t *testing.T) {
	matcher := domain.NewMatcher([]string{"example.com", "\xff.example"}, nil, false)
	if !matcher.Match("\xff.example") {
		t.Fatal("matcher built with an invalid UTF-8 label did not match the same bytes")
	}
	if matcher.Match("example.com") != true {
		t.Fatal("regular domain stopped matching")
	}
	for _, input := range []string{"\xff", "a\xff.example.com", "\xc3", "\xed\xa0\x80.example.com"} {
		_ = matcher.Match(input) // must not panic
	}
	if matcher.Match("\xff") {
		t.Fatal("invalid single byte matched unexpectedly")
	}

	adguard := domain.NewAdGuardMatcher([]string{"||example.com^"})
	for _, input := range []string{"\xff", "a\xff.example.com", "\xc3"} {
		_ = adguard.Match(input) // must not panic
	}
}

// TestAuditEmptyMatchers pins boundary construction: no rules is a valid matcher
// that matches nothing, and empty suffix items must not index an empty string.
func TestAuditEmptyMatchers(t *testing.T) {
	matcher := domain.NewMatcher(nil, nil, false)
	if matcher == nil || matcher.Match("example.com") {
		t.Fatal("empty matcher must be non-nil and match nothing")
	}
	domains, prefixes := matcher.Dump()
	if len(domains) != 0 || len(prefixes) != 0 {
		t.Fatalf("empty Dump = %v %v", domains, prefixes)
	}
	var buf bytes.Buffer
	if err := matcher.Write(&buf); err != nil {
		t.Fatal(err)
	}
	restored, err := domain.ReadMatcher(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if restored.Match("example.com") || restored.Match("") {
		t.Fatal("restored empty matcher matched")
	}

	withEmptySuffix := domain.NewMatcher(nil, []string{""}, false)
	if withEmptySuffix == nil || withEmptySuffix.Match("example.com") {
		t.Fatal("empty suffix must be ignored, not panic or match")
	}

	adguard := domain.NewAdGuardMatcher(nil)
	if adguard == nil || adguard.Match("example.com") {
		t.Fatal("empty AdGuard matcher must be non-nil and match nothing")
	}
	if len(adguard.Dump()) != 0 {
		t.Fatal("empty AdGuard Dump is not empty")
	}
}

// TestAuditMalformedSuccinctSetDumpDoesNotPanic starts from bytes, because a
// downloaded rule-set is untrusted input. A set with only the root terminator and
// the root leaf bit passes readSuccinctSet's counting validation and encodes the
// empty key; Dump used to index key[0] and panic.
func TestAuditMalformedSuccinctSetDumpDoesNotPanic(t *testing.T) {
	var wire bytes.Buffer
	err := varbin.Write(&wire, binary.BigEndian, r21SuccinctSetData{
		Leaves:      []uint64{^uint64(0)},
		LabelBitmap: []uint64{1},
	})
	if err != nil {
		t.Fatal(err)
	}
	matcher, err := domain.ReadMatcher(bytes.NewReader(wire.Bytes()))
	if err != nil {
		t.Fatalf("counting-valid set rejected: %v", err)
	}
	if !matcher.Match("") {
		t.Fatal("root leaf bit should match the empty key")
	}
	domains, _ := matcher.Dump()
	if len(domains) == 0 || domains[0] != "" {
		t.Fatalf("Dump of root leaf = %v, want the empty domain", domains)
	}
	// The value must be writeable back without panicking.
	var out bytes.Buffer
	if err = matcher.Write(&out); err != nil {
		t.Fatal(err)
	}
}

// TestAuditMatcherNormalRoundTrip covers the normal serialization path and the
// legacy suffix generator, plus Unicode labels.
func TestAuditMatcherNormalRoundTrip(t *testing.T) {
	matcher := domain.NewMatcher(
		[]string{"example.com", "example.org", "例子.测试"},
		[]string{".com.cn", ".org.cn", "sagernet.org"},
		false,
	)
	for _, match := range []string{"example.com", "example.org", "example.com.cn", "example.org.cn", "sagernet.org", "sing-box.sagernet.org", "例子.测试"} {
		if !matcher.Match(match) {
			t.Fatalf("%q should match", match)
		}
	}
	for _, miss := range []string{"example.cn", "example.com.evil", "notsagernet.org"} {
		if matcher.Match(miss) {
			t.Fatalf("%q should not match", miss)
		}
	}
	var buf bytes.Buffer
	if err := matcher.Write(&buf); err != nil {
		t.Fatal(err)
	}
	restored, err := domain.ReadMatcher(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if !restored.Match("sing-box.sagernet.org") || !restored.Match("例子.测试") || restored.Match("example.cn") {
		t.Fatal("restored matcher changed semantics")
	}
	domains, _ := matcher.Dump()
	foundUnicode := false
	for _, item := range domains {
		if item == "例子.测试" {
			foundUnicode = true
		}
	}
	if !foundUnicode {
		t.Fatalf("Dump lost Unicode domain: %v", domains)
	}

	legacy := domain.NewMatcher([]string{"legacy.example"}, []string{"legacy.org"}, true)
	if !legacy.Match("legacy.example") || !legacy.Match("legacy.org") || !legacy.Match("x.legacy.org") {
		t.Fatal("legacy matcher semantics changed")
	}
	var legacyBuf bytes.Buffer
	if err = legacy.Write(&legacyBuf); err != nil {
		t.Fatal(err)
	}
	legacyRestored, err := domain.ReadMatcher(bytes.NewReader(legacyBuf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if !legacyRestored.Match("x.legacy.org") {
		t.Fatal("legacy restored matcher lost suffix match")
	}
}

// TestAuditAdGuardNormalRoundTrip covers wildcard, suffix and Dump round trips.
func TestAuditAdGuardNormalRoundTrip(t *testing.T) {
	matcher := domain.NewAdGuardMatcher([]string{
		"||example.com^",
		"||wildcard.example",
		"|exact.example^",
		"pre*.example.org",
	})
	if !matcher.Match("sub.example.com") || !matcher.Match("example.com") {
		t.Fatal("suffix rule did not match")
	}
	if !matcher.Match("wildcard.example") || !matcher.Match("a.wildcard.example") {
		t.Fatal("wildcard suffix rule did not match")
	}
	if !matcher.Match("exact.example") || matcher.Match("x.exact.example") {
		t.Fatal("start-anchored rule boundaries changed")
	}
	var buf bytes.Buffer
	if err := matcher.Write(&buf); err != nil {
		t.Fatal(err)
	}
	restored, err := domain.ReadAdGuardMatcher(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if !restored.Match("sub.example.com") || !restored.Match("pre123.example.org") {
		t.Fatal("restored AdGuard matcher lost matches")
	}
	if len(matcher.Dump()) != 4 {
		t.Fatalf("AdGuard Dump returned %d lines, want 4", len(matcher.Dump()))
	}
}

// TestAuditAdGuardAnchorOnlyDump covers rules made only of anchors: Dump used to
// index key[-1] after removing the root/prefix marker from a now-empty key.
func TestAuditAdGuardAnchorOnlyDump(t *testing.T) {
	rules := []string{"||^", "^", "|^", "||", "|", "*"}
	matcher := domain.NewAdGuardMatcher(rules)
	got := append([]string(nil), matcher.Dump()...)
	want := append([]string(nil), rules...)
	sort.Strings(got)
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("anchor-only Dump = %q, want %q", got, want)
	}
}

// TestAuditMatcherConcurrent runs Read-only matching and independent
// serialization/deserialization from many goroutines; -race checks that the
// matcher carries no mutable per-call state.
func TestAuditMatcherConcurrent(t *testing.T) {
	matcher := domain.NewMatcher([]string{"example.com", "例子.测试"}, []string{"example.org"}, false)
	adguard := domain.NewAdGuardMatcher([]string{"||example.com^"})
	var buf bytes.Buffer
	if err := matcher.Write(&buf); err != nil {
		t.Fatal(err)
	}
	wire := buf.Bytes()
	var wg sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !matcher.Match("example.com") || !matcher.Match("例子.测试") || !adguard.Match("a.example.com") {
				t.Errorf("worker %d lost a match", worker)
			}
			restored, err := domain.ReadMatcher(bytes.NewReader(wire))
			if err != nil || !restored.Match("example.org") {
				t.Errorf("worker %d restore: %v", worker, err)
			}
			var out bytes.Buffer
			if err = adguard.Write(&out); err != nil {
				t.Errorf("worker %d write: %v", worker, err)
			}
		}()
	}
	wg.Wait()
}

// TestAuditMatcherVeryLongInput is a bounded performance/robustness check: a
// hostile-length domain must finish quickly and not match an unrelated rule.
func TestAuditMatcherVeryLongInput(t *testing.T) {
	matcher := domain.NewMatcher([]string{"example.com"}, []string{"example.org"}, false)
	long := strings.Repeat("a", 1<<18) + ".example.net"
	if matcher.Match(long) {
		t.Fatal("long unrelated domain matched")
	}
	adguard := domain.NewAdGuardMatcher([]string{"||example.com^", "a*b"})
	_ = adguard.Match(strings.Repeat("a", 1<<14) + "b")
}
