package notification

import (
	_ "embed"
	"encoding/csv"
	"net/netip"
	"strings"
	"sync"
)

// The IANA special-purpose registries are pinned to the snapshots
// NOTIFY-ADR-001 names by digest; the tables never refresh from the network.
//
//go:embed iana/iana-ipv4-special-registry-1.csv
var ianaIPv4CSV string

//go:embed iana/iana-ipv6-special-registry-1.csv
var ianaIPv6CSV string

// ianaRule is one registry row reduced to the prefix and the two columns the
// send gate reads (NOTIFY-ADR-001).
type ianaRule struct {
	prefix   netip.Prefix
	global   string
	reserved string
}

var (
	ianaOnce  sync.Once
	ianaRules = map[bool][]ianaRule{}
)

// loadIANATables parses the embedded registries once. Rows keep their file
// order so a same-length prefix tie resolves to the first row.
func loadIANATables() {
	ianaRules[true] = parseIANARegistry(ianaIPv4CSV, false)
	ianaRules[false] = parseIANARegistry(ianaIPv6CSV, true)
}

// parseIANARegistry reads one CSV registry. Footnotes in the address block are
// not part of the prefix value (NOTIFY-ADR-001).
func parseIANARegistry(source string, wantIPv6 bool) []ianaRule {
	reader := csv.NewReader(strings.NewReader(source))
	reader.FieldsPerRecord = -1
	rows, err := reader.ReadAll()
	if err != nil || len(rows) < 2 {
		return nil
	}
	rules := make([]ianaRule, 0, len(rows)-1)
	for _, row := range rows[1:] {
		if len(row) < 10 {
			continue
		}
		for _, block := range strings.Split(row[0], ",") {
			block = strings.TrimSpace(block)
			if note := strings.Index(block, " ["); note >= 0 {
				block = strings.TrimSpace(block[:note])
			}
			prefix, err := netip.ParsePrefix(block)
			if err != nil || prefix.Addr().Is6() != wantIPv6 {
				continue
			}
			rules = append(rules, ianaRule{
				prefix:   prefix.Masked(),
				global:   strings.TrimSpace(row[8]),
				reserved: strings.TrimSpace(row[9]),
			})
		}
	}
	return rules
}

// destinationIPAllowed applies NOTIFY-ADR-001's send gate to one resolved
// address: IPv4-mapped IPv6 is classified as IPv4, the longest matching
// registry prefix decides, and only Globally Reachable=True with
// Reserved-by-Protocol=False admits the address. Without a match only ordinary
// IPv4 unicast and IPv6 2000::/3 unicast are admitted.
func destinationIPAllowed(addr netip.Addr) bool {
	if !addr.IsValid() {
		return false
	}
	addr = addr.Unmap()
	ianaOnce.Do(loadIANATables)
	is4 := addr.Is4()
	rules := ianaRules[is4]
	bestBits := -1
	var best *ianaRule
	for index := range rules {
		rule := &rules[index]
		if !rule.prefix.Contains(addr) || rule.prefix.Bits() <= bestBits {
			continue
		}
		best = rule
		bestBits = rule.prefix.Bits()
	}
	if best != nil {
		return best.global == "True" && best.reserved == "False"
	}
	if is4 {
		// The multicast block is not part of the special-purpose registry and
		// is not ordinary unicast either.
		return !netip.MustParsePrefix("224.0.0.0/4").Contains(addr)
	}
	return netip.MustParsePrefix("2000::/3").Contains(addr)
}
