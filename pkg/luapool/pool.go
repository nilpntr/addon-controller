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

// Package luapool provides a compiled Lua bytecode (*lua.FunctionProto) cache
// and a sync.Pool of pre-initialized sandboxed gopher-lua VMs (*lua.LState).
//
// This eliminates repeated stdlib opening, module registration, and Lua script
// lexing/parsing/compilation on every template instantiation and health check.
package luapool

import (
	"strings"
	"sync"

	lua "github.com/yuin/gopher-lua"
	"github.com/yuin/gopher-lua/parse"

	sveltoslua "github.com/projectsveltos/libsveltos/lib/lua"
)

const maxCachedProtos = 1024

var (
	protoMu    sync.RWMutex
	protoCache = make(map[string]*lua.FunctionProto)

	poolsMu sync.RWMutex
	pools   = make(map[poolKey]*sync.Pool)
)

type poolKey struct {
	callStackSize int
	registrySize  int
}

// Compile returns a cached compiled *lua.FunctionProto for script.
// FunctionProto is immutable and safe to execute concurrently across distinct LStates.
func Compile(script string) (*lua.FunctionProto, error) {
	protoMu.RLock()
	if proto, ok := protoCache[script]; ok {
		protoMu.RUnlock()
		return proto, nil
	}
	protoMu.RUnlock()

	chunk, err := parse.Parse(strings.NewReader(script), "<script>")
	if err != nil {
		return nil, err
	}
	proto, err := lua.Compile(chunk, "<script>")
	if err != nil {
		return nil, err
	}

	protoMu.Lock()
	if len(protoCache) >= maxCachedProtos {
		for k := range protoCache {
			delete(protoCache, k)
			break
		}
	}
	protoCache[script] = proto
	protoMu.Unlock()
	return proto, nil
}

func getPool(opts lua.Options) *sync.Pool {
	k := poolKey{
		callStackSize: opts.CallStackSize,
		registrySize:  opts.RegistrySize,
	}
	poolsMu.RLock()
	p, ok := pools[k]
	poolsMu.RUnlock()
	if ok {
		return p
	}

	poolsMu.Lock()
	defer poolsMu.Unlock()
	if p, ok := pools[k]; ok {
		return p
	}
	p = &sync.Pool{
		New: func() any {
			var l *lua.LState
			if opts.CallStackSize == 0 && opts.RegistrySize == 0 {
				l = sveltoslua.NewSandboxedState()
			} else {
				l = sveltoslua.NewSandboxedState(opts)
			}
			sveltoslua.LoadModulesAndRegisterMethods(l)
			return l
		},
	}
	pools[k] = p
	return p
}

// Acquire returns a pre-initialized sandboxed *lua.LState with Sveltos modules loaded.
// Call Release(l, opts, ok) when done; pass ok=false if the VM encountered an error
// so a potentially dirty state is closed instead of returned to the pool.
func Acquire(opts lua.Options) *lua.LState {
	l := getPool(opts).Get().(*lua.LState)
	l.SetTop(0)
	return l
}

// Release returns l to the pool after clearing transient globals and stack,
// or closes l if healthy is false.
func Release(l *lua.LState, opts lua.Options, healthy bool) {
	if l == nil {
		return
	}
	if !healthy {
		l.Close()
		return
	}
	l.SetTop(0)
	l.SetGlobal("evaluate", lua.LNil)
	l.SetGlobal("resources", lua.LNil)
	l.SetGlobal("obj", lua.LNil)
	l.SetGlobal("metrics", lua.LNil)
	getPool(opts).Put(l)
}

// LoadProto executes a cached compiled FunctionProto inside l.
func LoadProto(l *lua.LState, proto *lua.FunctionProto) error {
	lfunc := l.NewFunctionFromProto(proto)
	l.Push(lfunc)
	return l.PCall(0, lua.MultRet, nil)
}
