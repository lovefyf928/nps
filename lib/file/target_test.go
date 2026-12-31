package file

import (
	"encoding/json"
	"sync"
	"testing"
)

func TestTargetHealth(t *testing.T) {
	target := &Target{TargetStr: "one\ntwo"}
	health := new(Health)
	check := func(want string) {
		t.Helper()
		if got, err := target.GetRandomTarget(); got != want || (err == nil) != (want != "") {
			t.Fatalf("want %q, got %q, %v", want, got, err)
		}
	}
	check("two")
	check("one")
	target.SetHealth(health, "one", false)
	target.SetHealth(health, "one", false)
	check("two")
	target.SetHealth(health, "two", false)
	check("")
	target.SetHealth(health, "on", true)
	check("")
	target.SetHealth(health, "one", true)
	target.SetHealth(health, "one", true)
	check("one")
	if len(target.TargetArr) != 1 || len(health.HealthRemoveArr) != 1 {
		t.Fatal("duplicate health reports changed the pool size")
	}
}

func TestConcurrentTargetSelection(t *testing.T) {
	target := &Target{TargetStr: "one\ntwo"}
	health := new(Health)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				target.SetHealth(health, "two", i%2 == 0)
				if got, err := target.GetRandomTarget(); err != nil || (got != "one" && got != "two") {
					t.Errorf("bad target: %q, %v", got, err)
					return
				}
				if _, err := json.Marshal(target); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
