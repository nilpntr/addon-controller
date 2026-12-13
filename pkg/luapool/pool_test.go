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
	"sync"
	"testing"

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
			l := luapool.Acquire(lua.Options{})
			ok := false
			defer func() { luapool.Release(l, lua.Options{}, ok) }()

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
			ok = true
		}(i)
	}
	wg.Wait()
}
