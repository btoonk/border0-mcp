package main

import (
	"context"
	"encoding/json"
	"fmt"
	"bytes"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type Input struct {
	Name string `json:"name" jsonschema:"the name of the person to greet"`
}

type Output struct {
	Greeting string `json:"greeting" jsonschema:"the greeting to tell to the user"`
}

// GetServersInput represents no input parameters.
type GetServersInput struct{}

// ServersResponse is a generic JSON object response.
type ServersResponse map[string]any

func SayHi(ctx context.Context, req *mcp.CallToolRequest, input Input) (
	*mcp.CallToolResult,
	Output,
	error,
) {
	return nil, Output{Greeting: "Hi " + input.Name}, nil
}

// -------------------------
// Shared state + resolution
// -------------------------

// State types (subset) used for resolution.
type stateStandaloneService struct {
    Name    string            `json:"name"`
    Type    string            `json:"type"`
    DNSName string            `json:"dns_name"`
    Tags    map[string]string `json:"tags"`
}

type statePeerService struct {
    Name           string `json:"name"`
    Type           string `json:"type"`
    IPv4Address    string `json:"ipv4_address"`
    IPv6Address    string `json:"ipv6_address"`
    DNSName        string `json:"dns_name"`
    UpstreamPort   int    `json:"upstream_port"`
    UpstreamType   string `json:"upstream_type"`
    UpstreamSSHType string `json:"upstream_ssh_type"`
}

type statePeer struct {
    ServicesV2 map[string]statePeerService `json:"services_v2"`
}

type border0State struct {
    StandaloneServices []stateStandaloneService `json:"standalone_services"`
    PeersV2            map[string]statePeer     `json:"peers_v2"`
}

// ServiceRecord aggregates fields needed to connect to a service.
type ServiceRecord struct {
    Name         string
    Type         string
    UpstreamType string
    UpstreamPort int
    IPv4Address  string
    IPv6Address  string
    DNSName      string
    Tags         map[string]string
}

func fetchState(ctx context.Context) (*border0State, error) {
    const socketPath = "/var/run/border0.sock"
    const url = "http://unix/state"
    d := &net.Dialer{}
    tr := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) { return d.DialContext(ctx, "unix", socketPath) }}
    httpClient := &http.Client{Transport: tr, Timeout: 10 * time.Second}
    r, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
    if err != nil { return nil, err }
    r.Header.Set("Accept", "application/json")
    r.Host = "localhost"
    resp, err := httpClient.Do(r)
    if err != nil { return nil, err }
    defer resp.Body.Close()
    if resp.StatusCode < 200 || resp.StatusCode >= 300 {
        b, _ := io.ReadAll(resp.Body)
        return nil, fmt.Errorf("GET %s: %s: %s", url, resp.Status, string(b))
    }
    body, err := io.ReadAll(resp.Body)
    if err != nil { return nil, err }
    var st border0State
    if err := json.Unmarshal(body, &st); err != nil { return nil, err }
    return &st, nil
}

func findServiceByName(ctx context.Context, name string) (*ServiceRecord, error) {
    st, err := fetchState(ctx)
    if err != nil { return nil, err }

    // Search peers first
    for _, p := range st.PeersV2 {
        for _, svc := range p.ServicesV2 {
            if svc.Name == name {
                return &ServiceRecord{
                    Name:         svc.Name,
                    Type:         svc.Type,
                    UpstreamType: chooseFirst(svc.UpstreamType, svc.UpstreamSSHType, svc.Type),
                    UpstreamPort: svc.UpstreamPort,
                    IPv4Address:  svc.IPv4Address,
                    IPv6Address:  svc.IPv6Address,
                    DNSName:      svc.DNSName,
                }, nil
            }
        }
    }
    // Search standalone
    for _, s := range st.StandaloneServices {
        if s.Name == name {
            upType := s.Type
            if t, ok := s.Tags["socket_type"]; ok && t != "" { upType = t }
            return &ServiceRecord{
                Name:         s.Name,
                Type:         s.Type,
                UpstreamType: upType,
                UpstreamPort: 0,
                IPv4Address:  "",
                IPv6Address:  "",
                DNSName:      s.DNSName,
                Tags:         s.Tags,
            }, nil
        }
    }
    return nil, fmt.Errorf("service %q not found", name)
}

func chooseFirst(vals ...string) string {
    for _, v := range vals { if v != "" { return v } }
    return ""
}

func resolveHost(sr *ServiceRecord) (string, error) {
    if sr.IPv4Address != "" { return sr.IPv4Address, nil }
    if sr.DNSName != "" { return sr.DNSName, nil }
    if sr.IPv6Address != "" { return sr.IPv6Address, nil }
    return "", fmt.Errorf("no address for service %q", sr.Name)
}

func defaultPortFor(upType, typ string) int {
    t := chooseFirst(upType, typ)
    switch t {
    case "ssh":
        return 22
    case "mysql":
        return 3306
    case "postgres":
        return 5432
    case "mongodb":
        return 27017
    case "http", "kubernetes":
        return 80
    case "https":
        return 443
    default:
        return 0
    }
}

// GetServers fetches the VPN services status from localhost and returns the JSON body.
func GetServers(ctx context.Context, req *mcp.CallToolRequest, input GetServersInput) (
	*mcp.CallToolResult,
	ServersResponse,
	error,
) {
	// Connect via Unix domain socket instead of TCP localhost:80
	const socketPath = "/var/run/border0.sock"
	const url = "http://unix/state"

	d := &net.Dialer{}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return d.DialContext(ctx, "unix", socketPath)
		},
	}
	httpClient := &http.Client{Transport: tr, Timeout: 10 * time.Second}

	r, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, nil, err
	}
	r.Header.Set("Accept", "application/json")
	// Optional: set logical host header expected by upstream
	r.Host = "localhost"

	resp, err := httpClient.Do(r)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return nil, nil, fmt.Errorf("GET %s: %s: %s", url, resp.Status, string(b))
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}

	// Minimal typed structs to extract the needed fields.
	type standaloneService struct {
		Name string            `json:"name"`
		Type string            `json:"type"`
		Tags map[string]string `json:"tags"`
	}
	type peerService struct {
		Name            string `json:"name"`
		Type            string `json:"type"`
		UpstreamPort    int    `json:"upstream_port"`
		UpstreamType    string `json:"upstream_type"`
		UpstreamSSHType string `json:"upstream_ssh_type"`
	}
	type peer struct {
		ServicesV2 map[string]peerService `json:"services_v2"`
	}
	type state struct {
		StandaloneServices []standaloneService `json:"standalone_services"`
		PeersV2            map[string]peer     `json:"peers_v2"`
	}

	var st state
	if err := json.Unmarshal(body, &st); err != nil {
		return nil, nil, err
	}

	// Aggregate unique services by name
	type serviceInfo struct {
		Name         string `json:"name"`
		Type         string `json:"type"`
		UpstreamType string `json:"upstream_type,omitempty"`
		UpstreamPort int    `json:"upstream_port,omitempty"`
	}
	byName := make(map[string]serviceInfo)

	// From standalone services
	for _, s := range st.StandaloneServices {
		si := serviceInfo{Name: s.Name, Type: s.Type}
		if t, ok := s.Tags["socket_type"]; ok && t != "" {
			si.UpstreamType = t
		} else {
			si.UpstreamType = s.Type
		}
		// upstream_port not provided for standalone; leave zero/omitted
		byName[si.Name] = si
	}

	// From peers' services
	for _, p := range st.PeersV2 {
		for _, svc := range p.ServicesV2 {
			si := serviceInfo{
				Name:         svc.Name,
				Type:         svc.Type,
				UpstreamPort: svc.UpstreamPort,
			}
			if svc.UpstreamType != "" {
				si.UpstreamType = svc.UpstreamType
			} else if svc.UpstreamSSHType != "" {
				si.UpstreamType = svc.UpstreamSSHType
			} else {
				si.UpstreamType = svc.Type
			}
			byName[si.Name] = si
		}
	}

	// Materialize list
	out := make([]serviceInfo, 0, len(byName))
	for _, v := range byName {
		out = append(out, v)
	}

	// Return under a top-level key
	return nil, ServersResponse{"services": out}, nil
}

// ExecSSHArgs are the required inputs for exec_ssh.
type ExecSSHArgs struct {
    ServiceName    string `json:"service_name" jsonschema:"name of the service to target"`
    Username       string `json:"username" jsonschema:"ssh username to use"`
    Command        string `json:"command" jsonschema:"non-interactive command to run"`
    TimeoutSeconds int    `json:"timeout_seconds,omitempty" jsonschema:"optional timeout in seconds"`
}

// ExecResult describes the outcome of exec_ssh.
type ExecResult struct {
    ExitCode int    `json:"exit_code"`
    Stdout   string `json:"stdout"`
    Stderr   string `json:"stderr"`
    Output   string `json:"output"` // stdout+stderr combined
}

// execSSH resolves the SSH target from /state and executes the command.
func execSSH(ctx context.Context, args ExecSSHArgs) (ExecResult, error) {
    if args.ServiceName == "" || args.Command == "" || args.Username == "" {
        return ExecResult{}, fmt.Errorf("service_name, username, and command are required")
    }

    sr, err := findServiceByName(ctx, args.ServiceName)
    if err != nil { return ExecResult{}, err }
    if sr.Type != "ssh" && sr.UpstreamType != "ssh" {
        return ExecResult{}, fmt.Errorf("service %q is not an ssh service", args.ServiceName)
    }

    host, err := resolveHost(sr)
    if err != nil { return ExecResult{}, err }
    port := sr.UpstreamPort
    if port == 0 { port = defaultPortFor(sr.UpstreamType, sr.Type) }
    
    // Build SSH command
    ctxRun := ctx
    var cancel context.CancelFunc
    if args.TimeoutSeconds > 0 {
        ctxRun, cancel = context.WithTimeout(ctx, time.Duration(args.TimeoutSeconds)*time.Second)
        defer cancel()
    }

    cmd := exec.CommandContext(
        ctxRun,
        "ssh",
        "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-p", strconv.Itoa(port),
        fmt.Sprintf("%s@%s", args.Username, host),
        args.Command,
    )
    var stdout, stderr bytes.Buffer
    cmd.Stdout = &stdout
    cmd.Stderr = &stderr
    err = cmd.Run()

    // Prepare result
    res := ExecResult{
        Stdout:   stdout.String(),
        Stderr:   stderr.String(),
        Output:   stdout.String() + stderr.String(),
        ExitCode: 0,
    }
    if err != nil {
        if ee, ok := err.(*exec.ExitError); ok {
            res.ExitCode = ee.ExitCode()
        } else {
            return res, err
        }
    }
    return res, nil
}

// --------------
// DB exec helpers
// --------------

type ExecDBArgs struct {
    ServiceName    string `json:"service_name" jsonschema:"name of the database service to target"`
    Engine         string `json:"engine,omitempty" jsonschema:"database engine: mysql or postgres (for exec_database)"`
    Database       string `json:"database,omitempty" jsonschema:"database/schema name (optional)"`
    Query          string `json:"query" jsonschema:"SQL query to execute"`
    TimeoutSeconds int    `json:"timeout_seconds,omitempty" jsonschema:"optional timeout in seconds"`
}

func execMySQL(ctx context.Context, args ExecDBArgs) (ExecResult, error) {
    if args.ServiceName == "" || args.Query == "" {
        return ExecResult{}, fmt.Errorf("service_name and query are required")
    }
    sr, err := findServiceByName(ctx, args.ServiceName)
    if err != nil { return ExecResult{}, err }
    if sr.UpstreamType != "mysql" && sr.Type != "mysql" {
        return ExecResult{}, fmt.Errorf("service %q is not a mysql service", args.ServiceName)
    }
    host, err := resolveHost(sr)
    if err != nil { return ExecResult{}, err }
    port := sr.UpstreamPort
    if port == 0 { port = 3306 }

    ctxRun := ctx
    var cancel context.CancelFunc
    if args.TimeoutSeconds > 0 { ctxRun, cancel = context.WithTimeout(ctx, time.Duration(args.TimeoutSeconds)*time.Second); defer cancel() }

    cmdArgs := []string{"-h", host, "-P", strconv.Itoa(port)}
    if args.Database != "" { cmdArgs = append(cmdArgs, "-D", args.Database) }
    cmdArgs = append(cmdArgs, "-e", args.Query)
    cmd := exec.CommandContext(ctxRun, "mysql", cmdArgs...)
    var stdout, stderr bytes.Buffer
    cmd.Stdout = &stdout
    cmd.Stderr = &stderr
    err = cmd.Run()
    res := ExecResult{Stdout: stdout.String(), Stderr: stderr.String(), Output: stdout.String() + stderr.String()}
    if err != nil {
        if ee, ok := err.(*exec.ExitError); ok { res.ExitCode = ee.ExitCode() } else { return res, err }
    }
    return res, nil
}

func execPostgres(ctx context.Context, args ExecDBArgs) (ExecResult, error) {
    if args.ServiceName == "" || args.Query == "" {
        return ExecResult{}, fmt.Errorf("service_name and query are required")
    }
    sr, err := findServiceByName(ctx, args.ServiceName)
    if err != nil { return ExecResult{}, err }
    if sr.UpstreamType != "postgres" && sr.Type != "postgres" {
        return ExecResult{}, fmt.Errorf("service %q is not a postgres service", args.ServiceName)
    }
    host, err := resolveHost(sr)
    if err != nil { return ExecResult{}, err }
    port := sr.UpstreamPort
    if port == 0 { port = 5432 }

    ctxRun := ctx
    var cancel context.CancelFunc
    if args.TimeoutSeconds > 0 { ctxRun, cancel = context.WithTimeout(ctx, time.Duration(args.TimeoutSeconds)*time.Second); defer cancel() }

    cmdArgs := []string{"-h", host, "-p", strconv.Itoa(port)}
    if args.Database != "" { cmdArgs = append(cmdArgs, "-d", args.Database) }
    cmdArgs = append(cmdArgs, "-c", args.Query)
    cmd := exec.CommandContext(ctxRun, "psql", cmdArgs...)
    var stdout, stderr bytes.Buffer
    cmd.Stdout = &stdout
    cmd.Stderr = &stderr
    err = cmd.Run()
    res := ExecResult{Stdout: stdout.String(), Stderr: stderr.String(), Output: stdout.String() + stderr.String()}
    if err != nil {
        if ee, ok := err.(*exec.ExitError); ok { res.ExitCode = ee.ExitCode() } else { return res, err }
    }
    return res, nil
}

func execDatabase(ctx context.Context, args ExecDBArgs) (ExecResult, error) {
    switch args.Engine {
    case "mysql":
        return execMySQL(ctx, args)
    case "postgres", "postgresql":
        args.Engine = "postgres"
        return execPostgres(ctx, args)
    default:
        return ExecResult{}, fmt.Errorf("unsupported engine %q (must be mysql or postgres)", args.Engine)
    }
}

// ---------------
// MongoDB helper
// ---------------

type ExecMongoArgs struct {
    ServiceName    string `json:"service_name" jsonschema:"name of the mongodb service to target"`
    Username       string `json:"username,omitempty" jsonschema:"mongodb username (optional)"`
    Password       string `json:"password,omitempty" jsonschema:"mongodb password (optional)"`
    Database       string `json:"database,omitempty" jsonschema:"database name (optional)"`
    Script         string `json:"script" jsonschema:"JavaScript (mongosh) snippet to run"`
    TimeoutSeconds int    `json:"timeout_seconds,omitempty" jsonschema:"optional timeout in seconds"`
}

func execMongo(ctx context.Context, args ExecMongoArgs) (ExecResult, error) {
    if args.ServiceName == "" || args.Script == "" {
        return ExecResult{}, fmt.Errorf("service_name and script are required")
    }
    sr, err := findServiceByName(ctx, args.ServiceName)
    if err != nil { return ExecResult{}, err }
    if sr.UpstreamType != "mongodb" && sr.Type != "mongodb" {
        return ExecResult{}, fmt.Errorf("service %q is not a mongodb service", args.ServiceName)
    }
    host, err := resolveHost(sr)
    if err != nil { return ExecResult{}, err }
    port := sr.UpstreamPort
    if port == 0 { port = 27017 }

    ctxRun := ctx
    var cancel context.CancelFunc
    if args.TimeoutSeconds > 0 { ctxRun, cancel = context.WithTimeout(ctx, time.Duration(args.TimeoutSeconds)*time.Second); defer cancel() }

    cmdArgs := []string{"--host", host, "--port", strconv.Itoa(port), "--quiet", "--eval", args.Script}
    if args.Database != "" { cmdArgs = append(cmdArgs, args.Database) }
    if args.Username != "" { cmdArgs = append(cmdArgs, "--username", args.Username) }
    if args.Password != "" { cmdArgs = append(cmdArgs, "--password", args.Password) }
    cmd := exec.CommandContext(ctxRun, "mongosh", cmdArgs...)
    var stdout, stderr bytes.Buffer
    cmd.Stdout = &stdout
    cmd.Stderr = &stderr
    err = cmd.Run()
    res := ExecResult{Stdout: stdout.String(), Stderr: stderr.String(), Output: stdout.String() + stderr.String()}
    if err != nil {
        if ee, ok := err.(*exec.ExitError); ok { res.ExitCode = ee.ExitCode() } else { return res, err }
    }
    return res, nil
}

// ------------------
// Kubernetes helper
// ------------------

type KubeResult struct {
    StatusCode int               `json:"status_code"`
    Headers    map[string]string `json:"headers"`
    Body       string            `json:"body"`
}

type ExecKubeArgs struct {
    ServiceName    string            `json:"service_name" jsonschema:"name of the kubernetes service to target"`
    Method         string            `json:"method" jsonschema:"HTTP method (GET,POST,...)"`
    Path           string            `json:"path" jsonschema:"API path starting with /"`
    Headers        map[string]string `json:"headers,omitempty" jsonschema:"optional headers to include"`
    Body           string            `json:"body,omitempty" jsonschema:"optional request body"`
    TimeoutSeconds int               `json:"timeout_seconds,omitempty" jsonschema:"optional timeout in seconds"`
}

func execKubernetes(ctx context.Context, args ExecKubeArgs) (KubeResult, error) {
    if args.ServiceName == "" || args.Path == "" { return KubeResult{}, fmt.Errorf("service_name and path are required") }
    if args.Method == "" { args.Method = http.MethodGet }
    sr, err := findServiceByName(ctx, args.ServiceName)
    if err != nil { return KubeResult{}, err }
    host, err := resolveHost(sr)
    if err != nil { return KubeResult{}, err }
    // Per instruction, use port 80 regardless of upstream_port
    url := fmt.Sprintf("http://%s:%d%s", host, 80, args.Path)

    ctxRun := ctx
    var cancel context.CancelFunc
    if args.TimeoutSeconds > 0 { ctxRun, cancel = context.WithTimeout(ctx, time.Duration(args.TimeoutSeconds)*time.Second); defer cancel() }

    var body io.Reader
    if args.Body != "" { body = bytes.NewBufferString(args.Body) }
    req, err := http.NewRequestWithContext(ctxRun, args.Method, url, body)
    if err != nil { return KubeResult{}, err }
    // Route by service name host
    req.Host = args.ServiceName
    for k, v := range args.Headers { req.Header.Set(k, v) }
    if req.Header.Get("Accept") == "" { req.Header.Set("Accept", "application/json") }

    resp, err := http.DefaultClient.Do(req)
    if err != nil { return KubeResult{}, err }
    defer resp.Body.Close()
    respBody, _ := io.ReadAll(resp.Body)
    headers := make(map[string]string)
    for k, vs := range resp.Header { if len(vs) > 0 { headers[k] = vs[0] } }
    return KubeResult{StatusCode: resp.StatusCode, Headers: headers, Body: string(respBody)}, nil
}

func main() {
    // Build a function that returns a new MCP server instance with our tools.
    newServer := func() *mcp.Server {
        s := mcp.NewServer(&mcp.Implementation{Name: "greeter", Version: "v1.0.0"}, nil)
        mcp.AddTool(s, &mcp.Tool{Name: "greet", Description: "say hi"}, SayHi)
        mcp.AddTool(s, &mcp.Tool{Name: "get_servers", Description: "Use this to get a list of all servers you have access to"}, GetServers)
        mcp.AddTool(s, &mcp.Tool{
            Name:        "exec_ssh",
            Description: "Run a non-interactive SSH command on the chosen service",
        }, func(ctx context.Context, req *mcp.CallToolRequest, args ExecSSHArgs) (*mcp.CallToolResult, ExecResult, error) {
            result, err := execSSH(ctx, args)
            if err != nil {
                // Return a tool error with the error message in content
                return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}}}, ExecResult{}, nil
            }
            return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: result.Output}}}, result, nil
        })
        mcp.AddTool(s, &mcp.Tool{
            Name:        "exec_mysql",
            Description: "Run a SQL query on a MySQL service using the mysql client",
        }, func(ctx context.Context, req *mcp.CallToolRequest, args ExecDBArgs) (*mcp.CallToolResult, ExecResult, error) {
            result, err := execMySQL(ctx, args)
            if err != nil { return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}}}, ExecResult{}, nil }
            return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: result.Output}}}, result, nil
        })
        mcp.AddTool(s, &mcp.Tool{
            Name:        "exec_postgres",
            Description: "Run a SQL query on a Postgres service using the psql client",
        }, func(ctx context.Context, req *mcp.CallToolRequest, args ExecDBArgs) (*mcp.CallToolResult, ExecResult, error) {
            result, err := execPostgres(ctx, args)
            if err != nil { return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}}}, ExecResult{}, nil }
            return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: result.Output}}}, result, nil
        })
        mcp.AddTool(s, &mcp.Tool{
            Name:        "exec_mongodb",
            Description: "Run a JavaScript snippet on a MongoDB service using the mongosh client",
        }, func(ctx context.Context, req *mcp.CallToolRequest, args ExecMongoArgs) (*mcp.CallToolResult, ExecResult, error) {
            result, err := execMongo(ctx, args)
            if err != nil { return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}}}, ExecResult{}, nil }
            return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: result.Output}}}, result, nil
        })
        mcp.AddTool(s, &mcp.Tool{
            Name:        "exec_database",
            Description: "Run a SQL query on a supported database. Engine must be mysql or postgres",
        }, func(ctx context.Context, req *mcp.CallToolRequest, args ExecDBArgs) (*mcp.CallToolResult, ExecResult, error) {
            result, err := execDatabase(ctx, args)
            if err != nil { return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}}}, ExecResult{}, nil }
            return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: result.Output}}}, result, nil
        })
        mcp.AddTool(s, &mcp.Tool{
            Name:        "exec_kubernetes",
            Description: "Call the Kubernetes API for a service using HTTP on port 80 via the service name host.",
        }, func(ctx context.Context, req *mcp.CallToolRequest, args ExecKubeArgs) (*mcp.CallToolResult, KubeResult, error) {
            result, err := execKubernetes(ctx, args)
            if err != nil { return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}}}, KubeResult{}, nil }
            return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: result.Body}}}, result, nil
        })
        return s
    }

	// Create a Streamable HTTP handler (streaming over HTTP).
	handler := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server { return newServer() }, nil)

	// Determine listen address.
	addr := ":8080"
	if p := os.Getenv("PORT"); p != "" {
		addr = ":" + p
	}

	log.Printf("MCP streamable HTTP server listening on %s", addr)
	if err := http.ListenAndServe(addr, handler); err != nil {
		log.Fatal(err)
	}
}
