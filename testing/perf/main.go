package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	commonv1 "github.com/ndhaka007/payments/gen/common/v1"
	ledgerv1 "github.com/ndhaka007/payments/gen/ledger/v1"
	paymentv1 "github.com/ndhaka007/payments/gen/payment/v1"
	quotev1 "github.com/ndhaka007/payments/gen/quote/v1"
	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/config"
	"github.com/ndhaka007/payments/pkg/id"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type BenchResult struct {
	Suite      string
	Workers    int
	Requests   int
	Errors     int64
	Aborted409 int64
	Elapsed    time.Duration
	TPS        float64
	P50        time.Duration
	P95        time.Duration
	P99        time.Duration
	FirstErr   string
}

type workerAccount struct {
	tenantID  string
	token     string
	accountID string
}

func main() {
	addr := flag.String("addr", "localhost:9090", "gRPC server address")
	outDir := flag.String("out-dir", "testing/perf", "directory to write markdown performance report")
	mode := flag.String("mode", "single", "topology mode: single | scale")
	flag.Parse()

	cfg, err := config.Load("configs")
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config: %v\n", err)
		os.Exit(1)
	}

	jwtMgr := auth.NewJWTManager(cfg.Auth.JWTIssuer, cfg.Auth.JWTSecret, time.Hour)
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial grpc: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = conn.Close() }()

	ledgerClient := ledgerv1.NewLedgerServiceClient(conn)
	paymentClient := paymentv1.NewPaymentServiceClient(conn)
	quoteClient := quotev1.NewQuoteServiceClient(conn)

	authCtx := func(tok, idem string) context.Context {
		pairs := []string{"authorization", "Bearer " + tok}
		if idem != "" {
			pairs = append(pairs, "idempotency-key", idem)
		}
		return metadata.NewOutgoingContext(context.Background(), metadata.Pairs(pairs...))
	}

	// In "scale" mode, spread workers across 8 distinct tenants so writes distribute evenly
	// across ALL PostgreSQL shards while Envoy L7 balances across all 3 server replicas.
	setupWorkers := func(numWorkers int) []workerAccount {
		numTenants := 1
		if *mode == "scale" {
			numTenants = 8
		}
		tenants := make([]string, numTenants)
		tokens := make([]string, numTenants)
		for t := 0; t < numTenants; t++ {
			tenants[t] = id.NewTenant()
			tok, err := jwtMgr.Sign(tenants[t], "perf_runner", []string{"ledger:write", "payment:write", "quote:write"})
			if err != nil {
				panic(err)
			}
			tokens[t] = tok
		}

		out := make([]workerAccount, numWorkers)
		for i := 0; i < numWorkers; i++ {
			tIdx := i % numTenants
			resp, err := ledgerClient.CreateAccount(authCtx(tokens[tIdx], "acc-"+id.New("")), &ledgerv1.CreateAccountRequest{
				Code:        fmt.Sprintf("user:perf_%d:available:USD", i),
				AssetCode:   "USD",
				AccountType: "LIABILITY",
			})
			if err != nil {
				panic(fmt.Sprintf("setup CreateAccount: %v", err))
			}
			_, err = ledgerClient.Deposit(authCtx(tokens[tIdx], "seed-"+id.New("")), &ledgerv1.DepositRequest{
				AccountId: resp.GetId(),
				Money:     &commonv1.Money{Amount: "50000000", Asset: "USD"},
			})
			if err != nil {
				panic(fmt.Sprintf("setup seed Deposit: %v", err))
			}
			out[i] = workerAccount{tenantID: tenants[tIdx], token: tokens[tIdx], accountID: resp.GetId()}
		}
		return out
	}

	var results []BenchResult

	// SUITE 1: LedgerService.Deposit
	for _, w := range []int{32, 64} {
		wa := setupWorkers(w)
		res := runBench(fmt.Sprintf("Deposit (Double-Entry, %dw)", w), w, 1500, func(wi, seq int) error {
			a := wa[wi]
			_, err := ledgerClient.Deposit(authCtx(a.token, fmt.Sprintf("dep-%s-%d", a.tenantID, seq)), &ledgerv1.DepositRequest{
				AccountId: a.accountID,
				Money:     &commonv1.Money{Amount: "100", Asset: "USD"},
			})
			return err
		})
		results = append(results, res)
	}

	// SUITE 2: PaymentService.CreatePayment Domestic USD (32, 64, 128 workers)
	for _, w := range []int{32, 64, 128} {
		wa := setupWorkers(w)
		total := 1500
		if w == 128 {
			total = 2500
		}
		res := runBench(fmt.Sprintf("CreatePayment Domestic USD (8-Shard Striped, %dw)", w), w, total, func(wi, seq int) error {
			a := wa[wi]
			_, err := paymentClient.CreatePayment(authCtx(a.token, fmt.Sprintf("pay-%s-%d", a.tenantID, seq)), &paymentv1.CreatePaymentRequest{
				SourceAccountId: a.accountID,
				Source:          &commonv1.Money{Amount: "100", Asset: "USD"},
				Destination: &commonv1.Destination{
					Type:            "ACH",
					AccountNumber:   "123456789",
					BeneficiaryName: "Perf Merchant",
				},
			})
			return err
		})
		results = append(results, res)
	}

	// SUITE 3: Cross-Border Quote + Payment (USD -> USDC_BASE)
	for _, w := range []int{32, 64} {
		wa := setupWorkers(w)
		res := runBench(fmt.Sprintf("Cross-Border Quote+Payment USD->USDC_BASE (%dw)", w), w, 800, func(wi, seq int) error {
			a := wa[wi]
			qResp, err := quoteClient.CreateQuote(authCtx(a.token, fmt.Sprintf("qt-%s-%d", a.tenantID, seq)), &quotev1.CreateQuoteRequest{
				Source:    &commonv1.Money{Amount: "10000", Asset: "USD"},
				DestAsset: "USDC_BASE",
			})
			if err != nil {
				return err
			}
			_, err = paymentClient.CreatePayment(authCtx(a.token, fmt.Sprintf("xb-%s-%d", a.tenantID, seq)), &paymentv1.CreatePaymentRequest{
				SourceAccountId: a.accountID,
				Source:          &commonv1.Money{Amount: "10000", Asset: "USD"},
				QuoteId:         qResp.GetId(),
				Destination: &commonv1.Destination{
					Type:          "WALLET_EVM",
					WalletAddress: "0x71C7656EC7ab88b098defB751B7401B5f6d8976F",
				},
			})
			return err
		})
		results = append(results, res)
	}

	// SUITE 4: Read Scalability (GetBalance: 64, 128 workers)
	waR := setupWorkers(64)
	for _, w := range []int{64, 128} {
		res := runBench(fmt.Sprintf("GetBalance O(1) Read (%dw)", w), w, 6000, func(wi, _ int) error {
			a := waR[wi%len(waR)]
			_, err := ledgerClient.GetBalance(authCtx(a.token, ""), &ledgerv1.GetBalanceRequest{
				AccountId: a.accountID,
			})
			return err
		})
		results = append(results, res)
	}

	// SUITE 5: Mixed Realistic Workload (70% Read / 20% Domestic / 10% Cross-Border)
	{
		w := 64
		wa := setupWorkers(w)
		res := runBench("Mixed Workload 70% Read / 20% Domestic / 10% Cross-Border (64w)", w, 3000, func(wi, seq int) error {
			a := wa[wi]
			mod := seq % 10
			switch {
			case mod < 7:
				_, err := ledgerClient.GetBalance(authCtx(a.token, ""), &ledgerv1.GetBalanceRequest{AccountId: a.accountID})
				return err
			case mod < 9:
				_, err := paymentClient.CreatePayment(authCtx(a.token, fmt.Sprintf("mxp-%s-%d", a.tenantID, seq)), &paymentv1.CreatePaymentRequest{
					SourceAccountId: a.accountID,
					Source:          &commonv1.Money{Amount: "100", Asset: "USD"},
					Destination:     &commonv1.Destination{Type: "ACH", AccountNumber: "987654321", BeneficiaryName: "Mix Co"},
				})
				return err
			default:
				qResp, err := quoteClient.CreateQuote(authCtx(a.token, fmt.Sprintf("mxq-%s-%d", a.tenantID, seq)), &quotev1.CreateQuoteRequest{
					Source: &commonv1.Money{Amount: "5000", Asset: "USD"}, DestAsset: "USDC_BASE",
				})
				if err != nil {
					return err
				}
				_, err = paymentClient.CreatePayment(authCtx(a.token, fmt.Sprintf("mxx-%s-%d", a.tenantID, seq)), &paymentv1.CreatePaymentRequest{
					SourceAccountId: a.accountID,
					Source:          &commonv1.Money{Amount: "5000", Asset: "USD"},
					QuoteId:         qResp.GetId(),
					Destination:     &commonv1.Destination{Type: "WALLET_EVM", WalletAddress: "0x71C7656EC7ab88b098defB751B7401B5f6d8976F"},
				})
				return err
			}
		})
		results = append(results, res)
	}

	// SUITE 6: Idempotency Replay Storm (64 workers, SAME key)
	{
		wa := setupWorkers(1)
		a := wa[0]
		sharedKey := "storm-" + a.tenantID
		_, _ = ledgerClient.Deposit(authCtx(a.token, sharedKey), &ledgerv1.DepositRequest{
			AccountId: a.accountID,
			Money:     &commonv1.Money{Amount: "500", Asset: "USD"},
		})
		res := runBench("Idempotency Replay Storm (64w, Same Key)", 64, 3000, func(_, _ int) error {
			_, err := ledgerClient.Deposit(authCtx(a.token, sharedKey), &ledgerv1.DepositRequest{
				AccountId: a.accountID,
				Money:     &commonv1.Money{Amount: "500", Asset: "USD"},
			})
			return err
		})
		results = append(results, res)
	}

	now := time.Now()
	suffix := "perf-result.md"
	if *mode == "scale" {
		suffix = "scale-perf-result.md"
	}
	reportPath := filepath.Join(*outDir, fmt.Sprintf("%s-%s", now.Format("2006-01-02-150405"), suffix))
	if err := writeMarkdownReport(reportPath, now, *addr, *mode, results); err != nil {
		fmt.Fprintf(os.Stderr, "write report failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("\nPerformance report written to: %s\n", reportPath)
}

func runBench(name string, workers, total int, fn func(workerIdx, seq int) error) BenchResult {
	latencies := make([]time.Duration, total)
	var errCount atomic.Int64
	var abortedCount atomic.Int64
	var firstErr atomic.Value
	var seq atomic.Int64

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			for {
				i := int(seq.Add(1) - 1)
				if i >= total {
					return
				}
				t0 := time.Now()
				err := fn(workerIdx, i)
				latencies[i] = time.Since(t0)
				if err != nil {
					if status.Code(err) == codes.Aborted {
						abortedCount.Add(1)
					} else {
						errCount.Add(1)
						firstErr.CompareAndSwap(nil, err.Error())
					}
				}
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	res := BenchResult{
		Suite:      name,
		Workers:    workers,
		Requests:   total,
		Errors:     errCount.Load(),
		Aborted409: abortedCount.Load(),
		Elapsed:    elapsed,
		TPS:        float64(total) / elapsed.Seconds(),
		P50:        latencies[int(float64(total)*0.50)],
		P95:        latencies[int(float64(total)*0.95)],
		P99:        latencies[int(float64(total)*0.99)],
	}
	if v := firstErr.Load(); v != nil {
		res.FirstErr = v.(string)
	}

	fmt.Printf("[%s] %d reqs (%dw) in %s | TPS=%.1f | p50=%s p95=%s p99=%s | errs=%d\n",
		res.Suite, res.Requests, res.Workers, res.Elapsed.Round(time.Millisecond),
		res.TPS, res.P50.Round(100*time.Microsecond), res.P95.Round(100*time.Microsecond),
		res.P99.Round(100*time.Microsecond), res.Errors)
	return res
}

func writeMarkdownReport(path string, ts time.Time, addr, mode string, results []BenchResult) error {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("# Payments System Performance Test Report (%s mode)\n\n", strings.ToUpper(mode)))
	b.WriteString(fmt.Sprintf("- **Timestamp:** %s\n", ts.Format(time.RFC3339)))
	b.WriteString(fmt.Sprintf("- **Target gRPC Endpoint:** `%s`\n", addr))
	b.WriteString(fmt.Sprintf("- **Host:** `%s/%s` (%d CPUs)\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU()))
	if mode == "scale" {
		b.WriteString("- **Topology:** **3 `payments-server` replicas** behind **Envoy L7 HTTP/2 gRPC LB** + **2 Tenant-Sharded PostgreSQL 16 DBs** (8 tenants hashed across shards) + **2 `payments-worker` replicas** + Redis 7 + Kafka KRaft\n\n")
	} else {
		b.WriteString("- **Topology:** **1 `payments-server` container** + **1 PostgreSQL 16 DB** + **1 `payments-worker`** + Redis 7 + Kafka KRaft\n\n")
	}

	b.WriteString("## Benchmark Results\n\n")
	b.WriteString("| Load Profile | Clients | Requests | Errors | Elapsed | Measured TPS | p50 | p95 | p99 |\n")
	b.WriteString("| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |\n")

	for _, r := range results {
		b.WriteString(fmt.Sprintf("| %s | %d | %d | %d | %s | **%.1f req/s** | %s | %s | %s |\n",
			r.Suite, r.Workers, r.Requests, r.Errors,
			r.Elapsed.Round(time.Millisecond),
			r.TPS,
			r.P50.Round(100*time.Microsecond),
			r.P95.Round(100*time.Microsecond),
			r.P99.Round(100*time.Microsecond),
		))
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}
