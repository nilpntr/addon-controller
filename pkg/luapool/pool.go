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

// Package luapool provides a bounded LRU cache of immutable compiled Lua bytecode
// (*lua.FunctionProto) and a safe helper for creating fresh, sandboxed, context-bounded
// gopher-lua VMs (*lua.LState) per execution.
//
// Security note: *lua.LState instances are NEVER pooled across executions because a Lua
// script can mutate _G, metatables, package.loaded, or upvalues and exfiltrate or poison
// another tenant's execution. Compiled *lua.FunctionProto values are immutable bytecode
// and safe to share across isolated VMs.
package luapool

import (
	"container/list"
	"context"
	"crypto/sha256"
	"strings"
	"sync"
	"time"

	lua "github.com/yuin/gopher-lua"
	"github.com/yuin/gopher-lua/parse"

	sveltoslua "github.com/projectsveltos/libsveltos/lib/lua"
)

const (
	maxCachedProtos    = 1024
	maxCacheableScript = 256 * 1024 // 256 KiB cap prevents single huge script from pinning memory
	defaultLuaTimeout  = 10 * time.Second
)

type protoEntry struct {
	key   [32]byte
	proto *lua.FunctionProto
}

var (
	protoMu    sync.Mutex
	protoMap   = make(map[[32]byte]*list.Element, 64)
	protoLRU   = list.New()
)

// Compile returns a cached immutable compiled *lua.FunctionProto for script.
// FunctionProto is safe to execute concurrently across distinct isolated LStates.
func Compile(script string) (*lua.FunctionProto, error) {
	if len(script) > maxCacheableScript {
		chunk, err := parse.Parse(strings.NewReader(script), "<script>")
		if err != nil {
			return nil, err
		}
		return lua.Compile(chunk, "<script>")
	}

	key := sha256.Sum256([]byte(script))

	protoMu.Lock()
	if elem, ok := protoMap[key]; ok {
		protoLRU.MoveToFront(elem)
		proto := elem.Value.(*protoEntry).proto
		protoMu.Unlock()
		return proto, nil
	}
	protoMu.Unlock()

	chunk, err := parse.Parse(strings.NewReader(script), "<script>")
	if err != nil {
		return nil, err
	}
	proto, err := lua.Compile(chunk, "<script>")
	if err != nil {
		return nil, err
	}

	protoMu.Lock()
	if elem, ok := protoMap[key]; ok {
		protoLRU.MoveToFront(elem)
		proto = elem.Value.(*protoEntry).proto
		protoMu.Unlock()
		return proto, nil
	}
	for protoLRU.Len() >= maxCachedProtos {
		oldest := protoLRU.Back()
		if oldest == nil {
			break
		}
		protoLRU.Remove(oldest)
		delete(protoMap, oldest.Value.(*protoEntry).key)
	}
	elem := protoLRU.PushFront(&protoEntry{key: key, proto: proto})
	protoMap[key] = elem
	protoMu.Unlock()
	return proto, nil
}

// Acquire creates a fresh, isolated, sandboxed *lua.LState with Sveltos modules loaded
// and a default execution timeout context to prevent infinite-loop worker DoS.
// Always call Release(l, opts, ok) when done (which closes the state).
func Acquire(opts lua.Options) *lua.LState {
	l, _ := AcquireWithContext(context.Background(), opts)
	return l
}

// AcquireWithContext creates a fresh, isolated, sandboxed *lua.LState bound to ctx
// (enforcing defaultLuaTimeout when ctx has no shorter deadline) and returns the state
// along with a cancel function that must be invoked after Release.
func AcquireWithContext(ctx context.Context, opts lua.Options) (*lua.LState, context.CancelFunc) {
	var l *lua.LState
	if opts.CallStackSize == 0 && opts.RegistrySize == 0 {
		l = sveltoslua.NewSandboxedState()
	} else {
		l = sveltoslua.NewSandboxedState(opts)
	}
	sveltoslua.LoadModulesAndRegisterMethods(l)

	if ctx == nil {
		ctx = context.Background()
	}
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ctx, cancel = context.WithTimeout(ctx, defaultLuaTimeout)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	l.SetContext(ctx)
	return l, cancel
}

// Release closes l so no mutable VM state (globals, metatables, package.loaded) can
// ever leak across executions or tenants.
func Release(l *lua.LState, _ lua.Options, _ bool) {
	if l == nil {
		return
	}
	l.Close()
}

// LoadProto executes a cached compiled FunctionProto inside l.
func LoadProto(l *lua.LState, proto *lua.FunctionProto) error {
	lfunc := l.NewFunctionFromProto(proto)
	l.Push(lfunc)
	return l.PCall(0, lua.MultRet, nil)
}
