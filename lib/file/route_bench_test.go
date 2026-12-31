package file

import (
	"fmt"
	"net/http"
	"net/url"
	"testing"
)

func BenchmarkHostLookup(b *testing.B) {
	for _, n := range []int{10, 1024, 8192} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			db := &DbUtils{JsonDb: new(JsonDb)}
			for i := 0; i < n; i++ {
				h := &Host{Id: i, Host: fmt.Sprintf("site-%d.test", i), Location: "/", Scheme: "all"}
				db.JsonDb.Hosts.Store(i, h)
			}
			r := &http.Request{URL: &url.URL{Scheme: "https"}, RequestURI: "/test"}
			if _, err := db.GetInfoByHost("site-0.test:443", r); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if h, err := db.GetInfoByHost("site-0.test:443", r); err != nil || h.Id != 0 {
						b.Error("lookup failed")
						return
					}
				}
			})
		})
	}
}
