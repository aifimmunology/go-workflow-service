package server

import "testing"

func TestListenAddr(t *testing.T) {
	for _, c := range []struct {
		name         string
		cfg          Config
		addr         string
		remote, fail bool
	}{
		{"default is loopback", Config{}, "127.0.0.1:4880", false, false},
		{"PORT alone stays loopback", Config{Port: "9000"}, "127.0.0.1:9000", false, false},
		{"explicit loopback", Config{Listen: "127.0.0.1:5000"}, "127.0.0.1:5000", false, false},
		{"ipv6 loopback", Config{Listen: "[::1]:5000"}, "[::1]:5000", false, false},
		{"localhost", Config{Listen: "localhost:5000"}, "localhost:5000", false, false},
		{"all interfaces", Config{Listen: "0.0.0.0:4880"}, "0.0.0.0:4880", true, false},
		{"bare port form is all interfaces", Config{Listen: ":4880"}, ":4880", true, false},
		{"ipv6 any", Config{Listen: "[::]:4880"}, "[::]:4880", true, false},
		{"lan address", Config{Listen: "10.1.2.3:4880"}, "10.1.2.3:4880", true, false},
		{"hostname", Config{Listen: "example.internal:4880"}, "example.internal:4880", true, false},
		{"missing port", Config{Listen: "0.0.0.0"}, "", false, true},
	} {
		addr, remote, err := listenAddr(c.cfg)
		if (err != nil) != c.fail || addr != c.addr || remote != c.remote {
			t.Errorf("%s: got (%q, remote=%v, err=%v), want (%q, remote=%v, fail=%v)",
				c.name, addr, remote, err, c.addr, c.remote, c.fail)
		}
	}
}
