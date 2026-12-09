package socketstream

import (
	"net/netip"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

func TestParseSockets(t *testing.T) {
	const tcp = `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 00000000:2384 00000000:0000 0A 00000000:00000000 00:00000000 00000000 1000 0 42
   1: 0101000A:2384 0201000A:04D2 01 00000000:00000000 00:00000000 00000000 1000 0 43
   2: 0101000A:04D2 0201000A:2384 01 00000000:00000000 00:00000000 00000000 1000 0 44
   3: 0101000A:2384 0201000A:04D3 06 00000000:00000000 03:00000000 00000000 0 0 0
`
	const tcp6 = `  sl  local_address                         remote_address                        st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0000000000000000FFFF00000101000A:2384 0000000000000000FFFF00000301000A:04D2 01 00000000:00000000 00:00000000 00000000 1000 0 45
   1: B80D0120000000000000000001000000:2386 B80D0120000000000000000002000000:04D2 08 00000000:00000000 00:00000000 00000000 1000 0 46
`
	ports := map[uint16]bool{9092: true, 9094: true}
	want := []Socket{
		{netip.MustParseAddrPort("10.0.1.1:9092"), netip.MustParseAddrPort("10.0.1.2:1234"), "ESTABLISHED"},
		{netip.MustParseAddrPort("10.0.1.1:9092"), netip.MustParseAddrPort("10.0.1.2:1235"), "TIME_WAIT"},
		{netip.MustParseAddrPort("10.0.1.1:9092"), netip.MustParseAddrPort("10.0.1.3:1234"), "ESTABLISHED"},
		{netip.MustParseAddrPort("[2001:db8::1]:9094"), netip.MustParseAddrPort("[2001:db8::2]:1234"), "CLOSE_WAIT"},
	}
	got, err := parseSockets(iotest.OneByteReader(strings.NewReader(tcp+tcp6)), ports)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("parseSockets = %v, %v; want %v", got, err, want)
	}
	const empty = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
	if got, err := parseSockets(strings.NewReader(empty), ports); err != nil || len(got) != 0 {
		t.Fatalf("table with no rows = %v, %v; want empty successful sample", got, err)
	}
	for name, data := range map[string]string{
		"empty":           "",
		"missing newline": strings.TrimSuffix(tcp, "\n"),
		"no header":       "   1: 0101000A:2384 0201000A:04D2 01 00000000:00000000 00:00000000 00000000 1000 0 42\n",
		"truncated row":   tcp + "   4: 0101000A:2384 0201000A:04D2 01\n",
		"invalid hex":     tcp + "   4: 010G000A:2384 0201000A:04D2 01 00000000:00000000 00:00000000 00000000 1000 0 42\n",
	} {
		t.Run(name, func(t *testing.T) {
			if got, err := parseSockets(strings.NewReader(data), ports); err == nil || len(got) != 0 {
				t.Fatalf("invalid table = %v, %v; want error with no sockets", got, err)
			}
		})
	}
}
