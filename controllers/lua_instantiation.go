/*
Copyright 2024. projectsveltos.io. All rights reserved.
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

package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/go-logr/logr"
	lua "github.com/yuin/gopher-lua"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opentelemetry.io/otel/attribute"
	"github.com/projectsveltos/addon-controller/pkg/luapool"
	sveltosotel "github.com/projectsveltos/addon-controller/pkg/otel"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
	sveltoslua "github.com/projectsveltos/libsveltos/lib/lua"
)

type luaResult struct {
	// Resources is a list of Kubernetes resources
	Resources string `json:"resources"`
}

func instantiateWithLuaScript(ctx context.Context, config *rest.Config, c client.Client,
	clusterType libsveltosv1beta1.ClusterType, clusterNamespace, clusterName, script string,
	mgmtResources map[string]*unstructured.Unstructured, logger logr.Logger) (res string, retErr error) {
	ctx, span := sveltosotel.StartSpan(ctx, "lua.instantiate",
		attribute.Int("lua.script_len", len(script)))
	defer func() { sveltosotel.EndSpan(span, retErr) }()

	if script == "" {
		return "", nil
	}

	var luaCode string
	if luaConfigMap := getLuaConfigMap(); luaConfigMap != "" {
		configMap, err := collectLuaConfigMap(ctx)
		if err != nil {
			return "", err
		}
		var sb strings.Builder
		keys := make([]string, 0, len(configMap.Data))
		for k := range configMap.Data {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			sb.WriteString(configMap.Data[k])
			sb.WriteByte('\n')
		}
		sb.WriteString(script)
		luaCode = sb.String()
	} else {
		luaCode = script
	}

	proto, err := luapool.Compile(luaCode)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("compile lua failed: %v", err))
		return "", err
	}

	luaOpts := lua.Options{
		CallStackSize: getLuaCallStackSize(),
		RegistrySize:  getLuaRegistrySize(),
	}
	l, cancelLua := luapool.AcquireWithContext(ctx, luaOpts)
	vmHealthy := false
	defer func() {
		luapool.Release(l, luaOpts, vmHealthy)
		cancelLua()
	}()

	if err := luapool.LoadProto(l, proto); err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("doString failed: %v", err))
		return "", err
	}

	argTable := l.NewTable()
	for key, resource := range mgmtResources {
		if resource == nil {
			continue
		}
		lValue := sveltoslua.MapToTable(resource.UnstructuredContent())
		argTable.RawSetString(key, lValue)
	}

	l.SetGlobal("resources", argTable)

	if err := l.CallByParam(lua.P{
		Fn:      l.GetGlobal("evaluate"), // name of Lua function
		NRet:    1,                       // number of returned values
		Protect: true,                    // return err or panic
	}, argTable); err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to call evaluate function: %s", err.Error()))
		return "", err
	}

	lv := l.Get(-1)
	tbl, ok := lv.(*lua.LTable)
	if !ok {
		logger.V(logs.LogInfo).Info(sveltoslua.LuaTableError)
		return "", fmt.Errorf("%s", sveltoslua.LuaTableError)
	}

	// Fast path: read "resources" field directly from Lua table without JSON round-trip.
	resVal := tbl.RawGetString("resources")
	switch v := resVal.(type) {
	case lua.LString:
		vmHealthy = true
		return string(v), nil
	case *lua.LNilType:
		vmHealthy = true
		return "", nil
	}

	// Fallback for unusual return types to preserve exact error behavior.
	goResult := sveltoslua.ToGoValue(tbl)
	resultJson, err := json.Marshal(goResult)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to marshal result: %v", err))
		return "", err
	}

	var result luaResult
	err = json.Unmarshal(resultJson, &result)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to marshal result: %v", err))
		return "", err
	}

	vmHealthy = true
	return result.Resources, nil
}
