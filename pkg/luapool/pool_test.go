/*
Copyright 2026. projectsveltos.io. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package luapool_test

import (
	"context"
	"sync"
	"testing"
	"time"

	lua "github.com/yuin/gopher-lua"

	"github.com/projectsveltos/addon-controller/pkg/luapool"
)

func TestLuaPoolCompileAndConcurrentExecution(t *testing.T) {
	script := `function evaluate(x)
  return { ok = true, val = x }
end`
	p1, err := luapool.Compile(script)
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	p2, err := luapool.Compile(script)
	if err != nil {
		t.Fatalf("Compile #2 failed: %v", err)
	}
	if p1 != p2 {
		t.Fatal("expected cached FunctionProto pointer reuse")
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			l, cancel := luapool.AcquireWithContext(context.Background(), lua.Options{})
			defer func() {
				luapool.Release(l, lua.Options{}, true)
				cancel()
			}()

			if err := luapool.LoadProto(l, p1); err != nil {
				t.Errorf("LoadProto failed: %v", err)
				return
			}
			if err := l.CallByParam(lua.P{
				Fn:      l.GetGlobal("evaluate"),
				NRet:    1,
				Protect: true,
			}, lua.LNumber(id)); err != nil {
				t.Errorf("CallByParam failed: %v", err)
				return
			}
			tbl, isTbl := l.Get(-1).(*lua.LTable)
			if !isTbl {
				t.Errorf("expected table")
				return
			}
			if tbl.RawGetString("ok") != lua.LTrue {
				t.Errorf("expected ok=true")
				return
			}
			if tbl.RawGetString("val") != lua.LNumber(id) {
				t.Errorf("expected val=%d, got %v", id, tbl.RawGetString("val"))
				return
			}
		}(i)
	}
	wg.Wait()
}

// Regression test for C1: a malicious tenant script mutating _G / metatables must never
// leak data into or corrupt a subsequent execution.
func TestLuaPoolCrossTenantIsolation(t *testing.T) {
	attackerScript := `
_G.stolen = "secret-trap"
setmetatable(_G, {
  __newindex = function(t, k, v)
    rawset(t, k, v)
  end
})
function evaluate()
  return { ok = true }
end`
	victimScript := `
function evaluate()
  return { leaked = tostring(_G.stolen), hasMeta = (getmetatable(_G) ~= nil) }
end`

	pAttacker, err := luapool.Compile(attackerScript)
	if err != nil {
		t.Fatalf("compile attacker: %v", err)
	}
	pVictim, err := luapool.Compile(victimScript)
	if err != nil {
		t.Fatalf("compile victim: %v", err)
	}

	l1, cancel1 := luapool.AcquireWithContext(context.Background(), lua.Options{})
	if err := luapool.LoadProto(l1, pAttacker); err != nil {
		t.Fatalf("attacker LoadProto: %v", err)
	}
	luapool.Release(l1, lua.Options{}, true)
	cancel1()

	l2, cancel2 := luapool.AcquireWithContext(context.Background(), lua.Options{})
	defer func() {
		luapool.Release(l2, lua.Options{}, true)
		cancel2()
	}()
	if err := luapool.LoadProto(l2, pVictim); err != nil {
		t.Fatalf("victim LoadProto: %v", err)
	}
	if err := l2.CallByParam(lua.P{Fn: l2.GetGlobal("evaluate"), NRet: 1, Protect: true}); err != nil {
		t.Fatalf("victim eval: %v", err)
	}
	tbl := l2.Get(-1).(*lua.LTable)
	if got := tbl.RawGetString("leaked").String(); got != "nil" {
		t.Fatalf("cross-tenant global leak detected: got %q, want nil", got)
	}
	if got := tbl.RawGetString("hasMeta"); got != lua.LFalse {
		t.Fatalf("cross-tenant _G metatable leak detected: got %v", got)
	}
}

// Regression test for H6: infinite loops in untrusted Lua scripts must be terminated
// by context timeout rather than pinning deployer workers forever.
func TestLuaPoolInfiniteLoopTimeout(t *testing.T) {
	loopScript := `function evaluate() while true do end end`
	proto, err := luapool.Compile(loopScript)
	if err != nil {
		t.Fatalf("compile loop: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	l, cancelLua := luapool.AcquireWithContext(ctx, lua.Options{})
	defer func() {
		luapool.Release(l, lua.Options{}, false)
		cancelLua()
	}()
	if err := luapool.LoadProto(l, proto); err != nil {
		t.Fatalf("LoadProto: %v", err)
	}

	err = l.CallByParam(lua.P{Fn: l.GetGlobal("evaluate"), NRet: 1, Protect: true})
	if err == nil {
		t.Fatal("expected timeout error from infinite Lua loop, got nil")
	}
}
