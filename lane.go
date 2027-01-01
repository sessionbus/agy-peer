// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	kit "github.com/antst/sessionbus/bus/sdk/go"
	"github.com/sessionbus/peer-common/host"
	"github.com/sessionbus/peer-common/mcp"
)

const openTimeout = 35 * time.Second
const laneMCPServer = "sessionbus"

var laneOptions = []host.ArgumentRule{
	{Name: "--add-dir", TakesValue: true},
	{Name: "--agent", TakesValue: true},
	{Name: "--sandbox"},
	{Name: "--disable-telemetry"},
	{Name: "--allow-sessionbus"},
}

type lane struct {
	socket string
	worker *kit.Worker

	mu              sync.Mutex
	client          *acpClient
	child           *host.Child
	guard           *launchGuard
	endpoint        *laneEndpoint
	lock            *host.SessionLock
	id, cwd         string
	active          *laneRun
	settling        *kit.Run
	opened, closing bool
	closeOnce       sync.Once
	closeErr        error
}

type acpSession struct {
	SessionID string `json:"sessionId"`
	Modes     struct {
		CurrentModeID  string `json:"currentModeId"`
		AvailableModes []struct {
			ID string `json:"id"`
		} `json:"availableModes"`
	} `json:"modes"`
	Models struct {
		CurrentModelID  string `json:"currentModelId"`
		AvailableModels []struct {
			ModelID string `json:"modelId"`
		} `json:"availableModels"`
	} `json:"models"`
	ConfigOptions []struct {
		ID, Category string
		CurrentValue string `json:"currentValue"`
	} `json:"configOptions"`
}

func ServeLane(ctx context.Context) error {
	product := &lane{socket: kit.Socket()}
	product.worker = kit.NewWorker(product)
	return product.worker.Serve(ctx)
}

func (*lane) Hello(context.Context) (kit.HelloDescription, error) {
	return kit.HelloDescription{
		Product: Product, SupportsMessageRun: true,
		SupportedOpenFields: []string{"cwd", "permission_mode", "model", "reasoning_effort", "arguments"},
		ExtraArguments: []kit.ExtraArgument{
			{Name: "--add-dir", Description: "Add a native workspace directory", TakesValue: true},
			{Name: "--agent", Description: "Select a native AGY agent", TakesValue: true},
			{Name: "--sandbox", Description: "Enable Antigravity's terminal sandbox"},
			{Name: "--disable-telemetry", Description: "Disable native telemetry"},
			{Name: "--allow-sessionbus", Description: "Compatibility flag for older launch recipes; the managed tool already receives one-time approval"},
		},
	}, nil
}

func (p *lane) Open(ctx context.Context, request kit.OpenRequest) (result kit.OpenResult, err error) {
	ctx, cancel := context.WithTimeout(ctx, openTimeout)
	defer cancel()

	args, err := host.BuildArguments(request.Open.Arguments, laneOptions)
	if err != nil {
		return result, err
	}
	nativeArgs := []string{"acp", "--stdio"}
	// Retain the old option in saved launch recipes without forwarding it.
	// A flag-shaped native option value is still a value.
	for i := 0; i < len(args); i++ {
		name, _, attached := strings.Cut(args[i], "=")
		if name == "--allow-sessionbus" {
			continue
		}
		nativeArgs = append(nativeArgs, args[i])
		if !attached && (name == "--agent" || name == "--add-dir") {
			i++
			nativeArgs = append(nativeArgs, args[i])
		}
	}
	args = nativeArgs
	cwd := request.Open.Cwd
	if cwd == "" {
		cwd = "."
	}
	cwd, err = filepath.Abs(cwd)
	if err != nil {
		return result, err
	}
	executable, err := nativeExecutable()
	if err != nil {
		return result, err
	}
	self, err := os.Executable()
	if err != nil {
		return result, err
	}
	key, err := randomKey()
	if err != nil {
		return result, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, p.Close(context.Background(), kit.SessionCloseRequest{}))
		}
	}()
	lockID := key
	if request.ResumeSessionID != "" {
		if !nativeID.MatchString(request.ResumeSessionID) {
			return result, errors.New("invalid AGY resume identity")
		}
		lockID = request.ResumeSessionID
	}
	p.lock, err = host.AcquireSessionLock(p.socket, "agy", lockID)
	if err != nil {
		return result, err
	}
	p.endpoint, err = newLaneEndpoint(p.socket, key, p.action)
	if err != nil {
		return result, err
	}
	command, guard, err := guardedCommand(self, executable, args, true, nil, p.endpoint.Path)
	if err != nil {
		return result, err
	}
	command.Dir, command.Stderr, command.Env = cwd, os.Stderr, childEnvironment()
	child, input, output, err := host.StartChild(command, p.lock, p.endpoint.PrivateEndpoint)
	_ = guard.child.Close()
	if err != nil {
		guard.stop()
		return result, fmt.Errorf("start AGY ACP: %w", err)
	}
	p.mu.Lock()
	p.child, p.guard, p.cwd = child, guard, cwd
	client := newDuplexACP(input, output, p.receive, p.answer)
	p.client = client
	p.mu.Unlock()
	go p.watch(client)
	var init struct {
		ProtocolVersion int `json:"protocolVersion"`
		AgentInfo       struct {
			Name string `json:"name"`
		} `json:"agentInfo"`
		AgentCapabilities struct {
			LoadSession         bool                       `json:"loadSession"`
			SessionCapabilities map[string]json.RawMessage `json:"sessionCapabilities"`
			PromptCapabilities  struct {
				EmbeddedContext bool `json:"embeddedContext"`
			} `json:"promptCapabilities"`
		} `json:"agentCapabilities"`
	}
	if err = client.call(ctx, "initialize", map[string]any{
		"protocolVersion": 1, "clientCapabilities": map[string]any{},
	}, &init); err != nil {
		return result, err
	}
	if init.ProtocolVersion != 1 || init.AgentInfo.Name != "Antigravity ACP Server" {
		return result, errors.New("ACP initialize did not identify Antigravity")
	}
	if !init.AgentCapabilities.PromptCapabilities.EmbeddedContext {
		return result, errors.New("AGY ACP embedded context is required for Sessionbus lane messages")
	}
	method, params, err := laneSessionRequest(cwd, self, p.endpoint.Path, request.ResumeSessionID,
		init.AgentCapabilities.SessionCapabilities["resume"] != nil, init.AgentCapabilities.LoadSession)
	if err != nil {
		return result, err
	}
	var opened acpSession
	if err = client.call(ctx, method, params, &opened); err != nil {
		return result, err
	}
	id := opened.SessionID
	if request.ResumeSessionID != "" {
		if id != "" && id != request.ResumeSessionID {
			return result, errors.New("AGY resumed a different conversation")
		}
		id = request.ResumeSessionID
	}
	if !nativeID.MatchString(id) {
		return result, errors.New("AGY did not return a native conversation UUID")
	}
	if request.ResumeSessionID == "" {
		if err = p.lock.Rename(id); err != nil {
			return result, fmt.Errorf("bind native AGY conversation: %w", err)
		}
	}
	if err = configureSession(ctx, client, id, opened, request.Open); err != nil {
		return result, err
	}
	select {
	case <-ctx.Done():
		return result, fmt.Errorf("AGY Sessionbus MCP did not initialize: %w", ctx.Err())
	case <-client.done:
		return result, errors.New("AGY ACP closed before its Sessionbus tool initialized")
	case <-p.endpoint.ready:
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if client.failure() != nil || p.closing || !p.endpoint.monitorLane(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if !p.closing {
			// The MCP serving goroutine must not wait for its own endpoint.
			// Native transport retirement lets watch and the Worker close it.
			client.fail(errors.New("AGY Sessionbus MCP forwarder ended"))
		}
	}) {
		return result, errors.New("AGY lane lost its native connection during Open")
	}
	p.id, p.opened = id, true
	return kit.OpenResult{SessionID: id}, nil
}

func laneSessionRequest(cwd, executable, endpoint, resumeID string, canResume, canLoad bool) (string, map[string]any, error) {
	method := "session/new"
	params := map[string]any{
		"cwd": cwd,
		"mcpServers": []map[string]any{{
			"name": laneMCPServer, "command": executable, "args": []string{"__mcp"},
			"env": []map[string]string{{"name": endpointEnv, "value": endpoint}},
		}},
		// AGY 1.5.26 and later default client MCP servers to lazy loading.
		// The owned tool needs its direct ACP permission identity.
		"_meta": map[string]any{"antigravity": map[string]any{"eagerMcpServers": []string{laneMCPServer}}},
	}
	if resumeID != "" {
		switch {
		case canResume:
			method = "session/resume"
		case canLoad:
			method = "session/load"
		default:
			return "", nil, errors.New("AGY does not advertise native session resume")
		}
		params["sessionId"] = resumeID
	}
	return method, params, nil
}

func configureSession(ctx context.Context, client *acpClient, id string, opened acpSession, options kit.OpenOptions) error {
	if mode := options.PermissionMode; mode != "" && mode != "default" && mode != opened.Modes.CurrentModeID {
		available := false
		for _, item := range opened.Modes.AvailableModes {
			available = available || item.ID == mode
		}
		if !available {
			return fmt.Errorf("unsupported value permission_mode=%s", mode)
		}
		if err := client.call(ctx, "session/set_mode", map[string]string{"sessionId": id, "modeId": mode}, nil); err != nil {
			return err
		}
	}
	if model := options.Model; model != "" && model != opened.Models.CurrentModelID {
		if err := client.call(ctx, "session/set_model", map[string]string{"sessionId": id, "modelId": model}, nil); err != nil {
			return err
		}
	}
	if effort := options.ReasoningEffort; effort != "" {
		for _, option := range opened.ConfigOptions {
			if option.Category != "thought_level" && option.ID != "reasoning_effort" {
				continue
			}
			var configured acpSession
			if err := client.call(ctx, "session/set_config_option", map[string]string{
				"sessionId": id, "configId": option.ID, "value": effort,
			}, &configured); err != nil {
				return err
			}
			for _, updated := range configured.ConfigOptions {
				if updated.ID == option.ID && updated.CurrentValue == effort {
					return nil
				}
			}
			return errors.New("AGY did not confirm the requested reasoning effort")
		}
		return errors.New("AGY did not advertise a reasoning effort option")
	}
	return nil
}

func (p *lane) action(ctx context.Context, action string, args, _ json.RawMessage) (json.RawMessage, error) {
	p.mu.Lock()
	open, cwd := p.opened && !p.closing, p.cwd
	p.mu.Unlock()
	if !open {
		return nil, errors.New("AGY lane is not open")
	}
	bound, err := mcp.BindTransferPaths(action, args, cwd)
	if err != nil {
		return nil, err
	}
	return p.worker.Caller().Action(ctx, action, bound)
}

func (p *lane) watch(client *acpClient) {
	<-client.done
	p.mu.Lock()
	opened, closing, run, id := p.opened, p.closing, p.settling, p.id
	p.mu.Unlock()
	if !opened || closing {
		return
	}
	if run != nil {
		// The product callback may already have cleared the active slot.
		// Keep the worker connected until the SDK publishes its result.
		<-run.Done()
	}
	p.mu.Lock()
	closing = p.closing
	p.mu.Unlock()
	if closing {
		return
	}
	defer p.worker.Shutdown()
	// An ordinary close lets the SDK finish pending reads of that result.
	// Losing the close response as this worker disconnects is harmless.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.worker.Caller().Close(ctx, kit.SessionCloseRequest{SessionID: id}); err != nil {
		// A caller may already have won close admission. Give that close
		// the same bounded opportunity to drain its accepted reads.
		select {
		case <-p.worker.Closed():
		case <-ctx.Done():
		}
	}
}

func (p *lane) Close(ctx context.Context, _ kit.SessionCloseRequest) error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closing = true
		opened := p.opened
		endpoint, child, client, guard, lock := p.endpoint, p.child, p.client, p.guard, p.lock
		p.mu.Unlock()
		if child != nil {
			defer guard.stop()
			ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			if !opened || ctx.Err() != nil || client.endInput(ctx) != nil {
				_ = client.close()
			}
			select {
			case <-child.Done():
			case <-ctx.Done():
				_ = client.close()
				guard.stop()
				p.closeErr = fmt.Errorf("AGY native exit did not settle: %w", ctx.Err())
			}
			_ = child.Wait()
			select {
			case <-client.done:
			case <-ctx.Done():
				_ = client.close()
				<-client.done
			}
		}
		if endpoint != nil {
			p.closeErr = errors.Join(p.closeErr, endpoint.Close())
		}
		if lock != nil {
			p.closeErr = errors.Join(p.closeErr, lock.Close())
		}
	})
	return p.closeErr
}

func randomKey() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes[:]), nil
}
