// Command rls_columnar_bench measures TreeDB multi-tenant RLS isolation,
// declarative pushdown, pure/disjoint-part metadata aggregates, covering-index
// counts, mixed residual WHERE + IS NULL/IS NOT NULL pushdown, foreign JOIN
// semi-join lookups, and concurrent Monday-morning dashboard bursts.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

const (
	numTenants = 300
	targetTID  = "tenant_0042"
	multiTID1  = "tenant_0042"
	multiTID2  = "tenant_0107"
	multiTID3  = "tenant_0213"
)

var (
	categories = []string{"api", "auth", "billing", "db", "ingest", "ml", "search", "ui"}
	regions    = []string{"us-east", "us-west", "eu-west", "eu-cent", "ap-ne"}
	depts      = []string{"eng", "ops", "sales", "support"}
)

type queryResultRow struct {
	Dataset   string  `json:"dataset"`
	Mode      string  `json:"mode"`
	Route     string  `json:"route"`
	Rows      int     `json:"rows"`
	Examined  int64   `json:"examined"`
	DocsRead  int64   `json:"docs_read"`
	AvgMS     float64 `json:"avg_ms"`
	MinMS     float64 `json:"min_ms"`
	Err       string  `json:"err,omitempty"`
	ExtraNote string  `json:"note,omitempty"`
}

type burstResultRow struct {
	Dataset    string  `json:"dataset"`
	Mode       string  `json:"mode"`
	Route      string  `json:"route"`
	Queries    int     `json:"queries"`
	Concurrent int     `json:"concurrent"`
	DocsRead   int64   `json:"docs_read"`
	WallMS     float64 `json:"wall_ms"`
	QPS        float64 `json:"qps"`
	P50MS      float64 `json:"p50_ms"`
	P95MS      float64 `json:"p95_ms"`
	MaxMS      float64 `json:"max_ms"`
	Errors     int64   `json:"errors"`
}

type baselineRef struct {
	Repo        string            `json:"repo"`
	BaselineSHA string            `json:"baseline_sha"`
	PostSHA     string            `json:"post_sha"`
	Hardware    string            `json:"hardware"`
	Notes       string            `json:"notes"`
	Metrics     map[string]string `json:"metrics"`
}

type report struct {
	Timestamp   string           `json:"timestamp"`
	GoVersion   string           `json:"go_version"`
	GOOS        string           `json:"goos"`
	GOARCH      string           `json:"goarch"`
	NumCPU      int              `json:"num_cpu"`
	ScaleRows   int              `json:"scale_rows"`
	Scale1M     int              `json:"scale_1m_rows"`
	BaselineRef *baselineRef     `json:"baseline_ref,omitempty"`
	Queries     []queryResultRow `json:"queries"`
	Bursts      []burstResultRow `json:"bursts"`
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func formatTenant(i int) string {
	return fmt.Sprintf("tenant_%04d", i)
}

type eventAgg struct {
	cnt int64
	sum int64
}

func makeEventFields(tenantIdx int, seq int) (cat, reg, dept string, amount, denom int64, isNull bool) {
	h := splitmix64(uint64(tenantIdx)*1000003 + uint64(seq))
	cat = categories[h%uint64(len(categories))]
	reg = regions[(h>>8)%uint64(len(regions))]
	dept = depts[(h>>16)%uint64(len(depts))]
	amount = int64(10 + (h>>24)%990)
	denom = int64(1 + (h>>40)%9)
	isNull = (h>>48)%2 == 0
	return cat, reg, dept, amount, denom, isNull
}

func makeEventJSON(tenantIdx int, seq int) []byte {
	cat, reg, dept, amount, denom, isNull := makeEventFields(tenantIdx, seq)
	if isNull {
		return []byte(fmt.Sprintf(
			`{"tenant_id":%q,"category":%q,"region":%q,"dept":%q,"amount":%d,"denom":%d,"opt_note":null}`,
			formatTenant(tenantIdx), cat, reg, dept, amount, denom,
		))
	}
	return []byte(fmt.Sprintf(
		`{"tenant_id":%q,"category":%q,"region":%q,"dept":%q,"amount":%d,"denom":%d,"opt_note":"ok"}`,
		formatTenant(tenantIdx), cat, reg, dept, amount, denom,
	))
}

func expectedEventGroups(totalRows int, tenantSet map[int]bool, matchFn func(reg, dept string, amount, denom int64, isNull bool) bool) map[string]eventAgg {
	want := make(map[string]eventAgg)
	perTenant := totalRows / numTenants
	rem := totalRows % numTenants
	for tIdx := range tenantSet {
		count := perTenant
		if tIdx < rem {
			count++
		}
		for s := 0; s < count; s++ {
			cat, reg, dept, amount, denom, isNull := makeEventFields(tIdx, s)
			if matchFn != nil && !matchFn(reg, dept, amount, denom, isNull) {
				continue
			}
			a := want[cat]
			a.cnt++
			a.sum += amount
			want[cat] = a
		}
	}
	return want
}

func assertGroupAggs(ctx context.Context, cp *query.CompiledPlan, dataset, mode string, want map[string]eventAgg) error {
	res, err := cp.Execute(ctx)
	if err != nil {
		return fmt.Errorf("%s/%s verify execute: %w", dataset, mode, err)
	}
	got := make(map[string]eventAgg, len(res.Rows))
	for _, r := range res.Rows {
		if len(r.Values) < 3 {
			return fmt.Errorf("%s/%s verify: expected 3 columns (category,cnt,sum), got %d", dataset, mode, len(r.Values))
		}
		k := string(r.Values[0].Bytes)
		if _, dup := got[k]; dup {
			return fmt.Errorf("%s/%s verify: duplicate group key %q", dataset, mode, k)
		}
		got[k] = eventAgg{cnt: r.Values[1].I64, sum: r.Values[2].I64}
	}
	if len(got) != len(want) {
		return fmt.Errorf("%s/%s verify: got %d groups %v, want %d %v", dataset, mode, len(got), got, len(want), want)
	}
	for k, w := range want {
		if got[k] != w {
			return fmt.Errorf("%s/%s verify: group %q got=%+v, want=%+v", dataset, mode, k, got[k], w)
		}
	}
	return nil
}

func openBenchDB(dir string) (*collections.CollectionManager, func(), error) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		return nil, nil, err
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = cleanup()
	}, nil
}

func baseColumnStoreConfig(retained collections.ColumnRetainedPayloadPolicy) *collections.ColumnStoreConfig {
	return &collections.ColumnStoreConfig{
		Enabled:         true,
		RetainedPayload: retained,
		Columns: []collections.ColumnStoreColumn{
			{Name: "tenant_id", Path: "tenant_id", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "category", Path: "category", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "region", Path: "region", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "dept", Path: "dept", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "amount", Path: "amount", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "denom", Path: "denom", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "opt_note", Path: "opt_note", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart, Dictionary: true, Nullable: true},
		},
	}
}

func loadEvents(col *collections.Collection, totalRows int, clustered bool, flushEvery int) error {
	const batchSize = 5000
	ids := make([][]byte, 0, batchSize)
	docs := make([][]byte, 0, batchSize)
	sinceFlush := 0

	flushBatch := func(forceFlush bool) error {
		if len(ids) > 0 {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				return err
			}
			sinceFlush += len(ids)
			ids = ids[:0]
			docs = docs[:0]
		}
		if forceFlush || (flushEvery > 0 && sinceFlush >= flushEvery) {
			if err := col.Flush(); err != nil {
				return err
			}
			sinceFlush = 0
		}
		return nil
	}

	if clustered {
		perTenant := totalRows / numTenants
		rem := totalRows % numTenants
		for tIdx := 0; tIdx < numTenants; tIdx++ {
			count := perTenant
			if tIdx < rem {
				count++
			}
			for s := 0; s < count; s++ {
				ids = append(ids, []byte(fmt.Sprintf("e_%04d_%06d", tIdx, s)))
				docs = append(docs, makeEventJSON(tIdx, s))
				if len(ids) == batchSize {
					if err := flushBatch(false); err != nil {
						return err
					}
				}
			}
		}
	} else {
		for i := 0; i < totalRows; i++ {
			tIdx := i % numTenants
			ids = append(ids, []byte(fmt.Sprintf("e_%08d", i)))
			docs = append(docs, makeEventJSON(tIdx, i/numTenants))
			if len(ids) == batchSize {
				if err := flushBatch(false); err != nil {
					return err
				}
			}
		}
	}
	return flushBatch(true)
}

func q2GroupPlan(colName string, filter *query.Expr) query.QueryPlan {
	return query.QueryPlan{
		CollectionName: colName,
		Filter:         filter,
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "category", Expr: query.Field("category")}},
			Aggs: []query.AggSpec{
				{Name: "cnt", Op: query.AggCountStar},
				{Name: "total", Op: query.AggSum, Expr: query.Field("amount")},
			},
		},
	}
}

func timePlan(ctx context.Context, cp *query.CompiledPlan, warmup, iters int, dataset, mode string) queryResultRow {
	var last *query.QueryResult
	for i := 0; i < warmup; i++ {
		r, err := cp.Execute(ctx)
		if err != nil {
			return queryResultRow{Dataset: dataset, Mode: mode, Err: err.Error()}
		}
		last = r
	}
	minDur := time.Duration(math.MaxInt64)
	var total time.Duration
	for i := 0; i < iters; i++ {
		t0 := time.Now()
		r, err := cp.Execute(ctx)
		d := time.Since(t0)
		if err != nil {
			return queryResultRow{Dataset: dataset, Mode: mode, Err: err.Error()}
		}
		last = r
		total += d
		if d < minDur {
			minDur = d
		}
	}
	return queryResultRow{
		Dataset:  dataset,
		Mode:     mode,
		Route:    string(last.Stats.Route),
		Rows:     len(last.Rows),
		Examined: last.Stats.RowsExamined,
		DocsRead: last.Stats.PrimaryDocsRead,
		AvgMS:    float64(total.Microseconds()) / float64(iters) / 1000.0,
		MinMS:    float64(minDur.Microseconds()) / 1000.0,
	}
}

func q2CountOnlyPlan(colName string, filter *query.Expr) query.QueryPlan {
	return query.QueryPlan{
		CollectionName: colName,
		Filter:         filter,
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "category", Expr: query.Field("category")}},
			Aggs: []query.AggSpec{
				{Name: "cnt", Op: query.AggCountStar},
			},
		},
	}
}

func sidecarDocsRead(diag collections.ColumnPhysicalQueryDiagnostics) int64 {
	if diag.StorageSource == collections.ColumnPhysicalQueryStorageSourceRowScan {
		return int64(diag.RowsScanned)
	}
	return 0
}

func validateBurstConcurrent(concurrent int, fn func(ctx context.Context, tid int) error) error {
	var (
		wg      sync.WaitGroup
		readyWG sync.WaitGroup
		errOnce sync.Once
		first   error
	)
	startGate := make(chan struct{})
	for w := 0; w < concurrent; w++ {
		wg.Add(1)
		readyWG.Add(1)
		go func(tid int) {
			defer wg.Done()
			ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: formatTenant(tid)})
			readyWG.Done()
			<-startGate
			if err := fn(ctx, tid); err != nil {
				errOnce.Do(func() { first = err })
			}
		}(w)
	}
	readyWG.Wait()
	close(startGate)
	wg.Wait()
	return first
}

func assertCountOnlyGroups(ctx context.Context, cp *query.CompiledPlan, dataset, mode string, want map[string]eventAgg) error {
	res, err := cp.Execute(ctx)
	if err != nil {
		return fmt.Errorf("%s/%s verify execute: %w", dataset, mode, err)
	}
	got := make(map[string]int64, len(res.Rows))
	for _, r := range res.Rows {
		if len(r.Values) < 2 {
			return fmt.Errorf("%s/%s verify: expected 2 columns (category,cnt), got %d", dataset, mode, len(r.Values))
		}
		k := string(r.Values[0].Bytes)
		if _, dup := got[k]; dup {
			return fmt.Errorf("%s/%s verify: duplicate group key %q", dataset, mode, k)
		}
		got[k] = r.Values[1].I64
	}
	if len(got) != len(want) {
		return fmt.Errorf("%s/%s verify: got %d groups %v, want %d %v", dataset, mode, len(got), got, len(want), want)
	}
	for k, w := range want {
		if got[k] != w.cnt {
			return fmt.Errorf("%s/%s verify: group %q got=%d, want=%d", dataset, mode, k, got[k], w.cnt)
		}
	}
	return nil
}

func assertSidecarGroups(res collections.ColumnPhysicalQueryResult, dataset, mode string, want map[string]eventAgg) error {
	got := make(map[string]int64, len(res.Groups))
	for _, g := range res.Groups {
		if _, dup := got[g.Key]; dup {
			return fmt.Errorf("%s/%s verify: duplicate group key %q", dataset, mode, g.Key)
		}
		got[g.Key] = int64(g.Count)
	}
	if len(got) != len(want) {
		return fmt.Errorf("%s/%s verify: got %d groups %v, want %d %v", dataset, mode, len(got), got, len(want), want)
	}
	for k, w := range want {
		if got[k] != w.cnt {
			return fmt.Errorf("%s/%s verify: group %q got=%d, want=%d", dataset, mode, k, got[k], w.cnt)
		}
	}
	return nil
}

func expectedTopAmounts(totalRows int, tenantIdx int, limit int, matchFn func(amount, denom int64) bool) []int64 {
	perTenant := totalRows / numTenants
	count := perTenant
	if tenantIdx < totalRows%numTenants {
		count++
	}
	vals := make([]int64, 0, count)
	for s := 0; s < count; s++ {
		_, _, _, amount, denom, _ := makeEventFields(tenantIdx, s)
		if matchFn(amount, denom) {
			vals = append(vals, amount)
		}
	}
	sort.Slice(vals, func(i, j int) bool { return vals[i] > vals[j] })
	if len(vals) > limit {
		vals = vals[:limit]
	}
	return vals
}

func runBurst(dataset, mode string, concurrent, chartsPerTenant int, fn func(ctx context.Context, chart int) (route string, docsRead int64, err error)) burstResultRow {
	runtime.GC()
	total := concurrent * chartsPerTenant
	lats := make([]time.Duration, total)
	routes := make([]string, total)
	var docsTotal atomic.Int64
	var errs atomic.Int64
	var (
		wg      sync.WaitGroup
		readyWG sync.WaitGroup
	)
	startGate := make(chan struct{})
	for w := 0; w < concurrent; w++ {
		wg.Add(1)
		readyWG.Add(1)
		go func(tid int) {
			defer wg.Done()
			ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: formatTenant(tid)})
			readyWG.Done()
			<-startGate
			for c := 0; c < chartsPerTenant; c++ {
				idx := tid*chartsPerTenant + c
				q0 := time.Now()
				rt, dr, err := fn(ctx, c)
				lats[idx] = time.Since(q0)
				routes[idx] = rt
				docsTotal.Add(dr)
				if err != nil {
					errs.Add(1)
				}
			}
		}(w)
	}
	readyWG.Wait()
	t0 := time.Now()
	close(startGate)
	wg.Wait()
	wall := time.Since(t0)
	routeSet := make(map[string]struct{}, 2)
	for _, rt := range routes {
		if rt != "" {
			routeSet[rt] = struct{}{}
		}
	}
	routeList := make([]string, 0, len(routeSet))
	for rt := range routeSet {
		routeList = append(routeList, rt)
	}
	sort.Strings(routeList)
	routeSummary := ""
	if len(routeList) == 1 {
		routeSummary = routeList[0]
	} else if len(routeList) > 1 {
		routeSummary = "mixed:" + routeList[0]
		for _, rt := range routeList[1:] {
			routeSummary += "," + rt
		}
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	p50 := lats[len(lats)/2]
	p95Idx := (len(lats) * 95) / 100
	if p95Idx >= len(lats) {
		p95Idx = len(lats) - 1
	}
	p95 := lats[p95Idx]
	maxD := lats[len(lats)-1]
	return burstResultRow{
		Dataset:    dataset,
		Mode:       mode,
		Route:      routeSummary,
		Queries:    total,
		Concurrent: concurrent,
		DocsRead:   docsTotal.Load(),
		WallMS:     float64(wall.Microseconds()) / 1000.0,
		QPS:        float64(total) / wall.Seconds(),
		P50MS:      float64(p50.Microseconds()) / 1000.0,
		P95MS:      float64(p95.Microseconds()) / 1000.0,
		MaxMS:      float64(maxD.Microseconds()) / 1000.0,
		Errors:     errs.Load(),
	}
}

func runEventsDataset(rootDir, name string, totalRows int, clustered, withTenantIdx bool, warmup, iters, burstConc int, rep *report) error {
	dir := filepath.Join(rootDir, name)
	mgr, cleanup, err := openBenchDB(dir)
	if err != nil {
		return err
	}
	defer cleanup()

	var idxs []collections.IndexDefinition
	if withTenantIdx {
		idxs = []collections.IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: collections.IndexValueString},
		}
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    name,
		Indexes: idxs,
		Options: collections.CollectionOptions{
			ColumnStore: baseColumnStoreConfig(collections.ColumnRetainedPayloadFull),
		},
	}); err != nil {
		return err
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		return err
	}
	tLoad := time.Now()
	if err := loadEvents(col, totalRows, clustered, 0); err != nil {
		return err
	}
	fmt.Printf("[%s] loaded %d rows in %s\n", name, totalRows, time.Since(tLoad).Round(time.Millisecond))

	wantSingle := expectedEventGroups(totalRows, map[int]bool{42: true}, nil)
	wantMulti := expectedEventGroups(totalRows, map[int]bool{42: true, 107: true, 213: true}, nil)
	wantMixedNull := expectedEventGroups(totalRows, map[int]bool{42: true}, func(_, _ string, amount, denom int64, isNull bool) bool {
		return isNull && amount*denom > 2000
	})
	wantMixedNotNull := expectedEventGroups(totalRows, map[int]bool{42: true}, func(_, _ string, amount, denom int64, isNull bool) bool {
		return !isNull && amount*denom > 2000
	})
	wantABAC := expectedEventGroups(totalRows, map[int]bool{42: true}, func(reg, dept string, _, _ int64, _ bool) bool {
		return reg == "us-east" && dept == "eng"
	})

	// 1. NoRLS_ExplicitTenant
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: false})
	explicitPlan, err := query.Compile(col, mgr, q2GroupPlan(name, query.Eq(query.Field("tenant_id"), query.Lit(query.StringValue(targetTID)))), query.QueryOptions{})
	if err != nil {
		return err
	}
	if err := assertGroupAggs(context.Background(), explicitPlan, name, "NoRLS_ExplicitTenant", wantSingle); err != nil {
		return err
	}
	rep.Queries = append(rep.Queries, timePlan(context.Background(), explicitPlan, warmup, iters, name, "NoRLS_ExplicitTenant"))

	// 2. Mixed residual WHERE + IS NULL / IS NOT NULL (NoRLS baseline)
	mixedFilter := query.And(
		query.Eq(query.Field("tenant_id"), query.Lit(query.StringValue(targetTID))),
		query.And(
			query.IsNull(query.Field("opt_note")),
			query.Gt(query.Bin(query.OpMul, query.Field("amount"), query.Field("denom")), query.Lit(query.Int64Value(2000))),
		),
	)
	mixedPlan, err := query.Compile(col, mgr, q2GroupPlan(name, mixedFilter), query.QueryOptions{})
	if err != nil {
		return err
	}
	if err := assertGroupAggs(context.Background(), mixedPlan, name, "MixedResidual_IsNull_NoRLS", wantMixedNull); err != nil {
		return err
	}
	rep.Queries = append(rep.Queries, timePlan(context.Background(), mixedPlan, warmup, iters, name, "MixedResidual_IsNull_NoRLS"))

	// 2b. Mixed residual WHERE + IS NOT NULL (NoRLS baseline)
	mixedNotNullFilter := query.And(
		query.Eq(query.Field("tenant_id"), query.Lit(query.StringValue(targetTID))),
		query.And(
			query.IsNotNull(query.Field("opt_note")),
			query.Gt(query.Bin(query.OpMul, query.Field("amount"), query.Field("denom")), query.Lit(query.Int64Value(2000))),
		),
	)
	mixedNotNullPlan, err := query.Compile(col, mgr, q2GroupPlan(name, mixedNotNullFilter), query.QueryOptions{})
	if err != nil {
		return err
	}
	if err := assertGroupAggs(context.Background(), mixedNotNullPlan, name, "MixedResidual_IsNotNull_NoRLS", wantMixedNotNull); err != nil {
		return err
	}
	rep.Queries = append(rep.Queries, timePlan(context.Background(), mixedNotNullPlan, warmup, iters, name, "MixedResidual_IsNotNull_NoRLS"))

	// 2c. Wave 2 W2-5: Mixed-filter RouteLateMaterializedTopN (SELECT * / _doc projection,
	// no secondary index on tenant_id -> execLateMaterializedTopNColumnar with fast/residual split).
	if !clustered && !withTenantIdx {
		topNFilter := query.And(
			query.Eq(query.Field("tenant_id"), query.Lit(query.StringValue(targetTID))),
			query.Gt(query.Bin(query.OpMul, query.Field("amount"), query.Field("denom")), query.Lit(query.Int64Value(2000))),
		)
		topNPlan, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: name,
			Filter:         topNFilter,
			OrderBy:        []query.OrderBySpec{{Field: "amount", Desc: true}},
			Limit:          10,
			PostProject: []query.NamedExpr{
				{Name: "_doc", Expr: query.Field("_doc")},
			},
		}, query.QueryOptions{})
		if err != nil {
			return err
		}
		if gotRoute := topNPlan.Explain().Route; gotRoute != query.RouteLateMaterializedTopN {
			return fmt.Errorf("%s/MixedResidual_LateMatTopN_NoRLS: route=%s, want %s", name, gotRoute, query.RouteLateMaterializedTopN)
		}
		topNRes, err := topNPlan.Execute(context.Background())
		if err != nil {
			return fmt.Errorf("%s/MixedResidual_LateMatTopN_NoRLS verify: %w", name, err)
		}
		wantTop := expectedTopAmounts(totalRows, 42, 10, func(amount, denom int64) bool {
			return amount*denom > 2000
		})
		if topNRes.Stats.Route != query.RouteLateMaterializedTopN || topNRes.Stats.PrimaryDocsRead != int64(len(wantTop)) {
			return fmt.Errorf("%s/MixedResidual_LateMatTopN_NoRLS: exec stats route=%s primary_docs_read=%d, want route=%s primary_docs_read=%d",
				name, topNRes.Stats.Route, topNRes.Stats.PrimaryDocsRead, query.RouteLateMaterializedTopN, len(wantTop))
		}
		if len(topNRes.Rows) != len(wantTop) {
			return fmt.Errorf("%s/MixedResidual_LateMatTopN_NoRLS: got %d rows, want %d", name, len(topNRes.Rows), len(wantTop))
		}
		for i, r := range topNRes.Rows {
			var doc struct {
				TenantID string `json:"tenant_id"`
				Amount   int64  `json:"amount"`
				Denom    int64  `json:"denom"`
			}
			if err := json.Unmarshal(r.Values[0].Bytes, &doc); err != nil {
				return fmt.Errorf("%s/MixedResidual_LateMatTopN_NoRLS unmarshal row[%d]: %w", name, i, err)
			}
			if doc.TenantID != targetTID || doc.Amount*doc.Denom <= 2000 || doc.Amount != wantTop[i] {
				return fmt.Errorf("%s/MixedResidual_LateMatTopN_NoRLS row[%d]: got=%+v, want amount=%d", name, i, doc, wantTop[i])
			}
		}
		rep.Queries = append(rep.Queries, timePlan(context.Background(), topNPlan, warmup, iters, name, "MixedResidual_LateMatTopN_NoRLS"))
	}

	// 3. RLS_DefaultEq_QueryExecute
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	rlsPlan, err := query.Compile(col, mgr, q2GroupPlan(name, nil), query.QueryOptions{})
	if err != nil {
		return err
	}
	rlsCountPlan, err := query.Compile(col, mgr, q2CountOnlyPlan(name, nil), query.QueryOptions{})
	if err != nil {
		return err
	}
	ctxSingle := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: targetTID})
	if err := assertGroupAggs(ctxSingle, rlsPlan, name, "RLS_DefaultEq_QueryExecute", wantSingle); err != nil {
		return err
	}
	rep.Queries = append(rep.Queries, timePlan(ctxSingle, rlsPlan, warmup, iters, name, "RLS_DefaultEq_QueryExecute"))

	// 4. RLS_MultiOrg_TenantIDs (3 tenants)
	ctxMulti := collections.WithPrincipal(context.Background(), collections.Principal{TenantIDs: []string{multiTID1, multiTID2, multiTID3}})
	if err := assertGroupAggs(ctxMulti, rlsPlan, name, "RLS_MultiOrg_TenantIDs", wantMulti); err != nil {
		return err
	}
	rep.Queries = append(rep.Queries, timePlan(ctxMulti, rlsPlan, warmup, iters, name, "RLS_MultiOrg_TenantIDs"))

	// 5. RLS_Declarative_ReadFilter (region='us-east' AND dept='eng')
	col.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ collections.Principal) ([]collections.RLSPredicate, bool) {
			return []collections.RLSPredicate{
				{Field: "region", Op: collections.RLSPredicateEq, StrVal: "us-east"},
				{Field: "dept", Op: collections.RLSPredicateEq, StrVal: "eng"},
			}, true
		},
	})
	if err := assertGroupAggs(ctxSingle, rlsPlan, name, "RLS_Declarative_ReadFilter", wantABAC); err != nil {
		return err
	}
	rep.Queries = append(rep.Queries, timePlan(ctxSingle, rlsPlan, warmup, iters, name, "RLS_Declarative_ReadFilter"))

	// 6. RLS_CustomABAC_Closure (row-level fallback)
	col.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, p collections.Principal, doc []byte) (bool, error) {
			var m struct {
				TenantID string `json:"tenant_id"`
				Region   string `json:"region"`
				Dept     string `json:"dept"`
			}
			if err := json.Unmarshal(doc, &m); err != nil {
				return false, err
			}
			return m.TenantID == p.TenantID && m.Region == "us-east" && m.Dept == "eng", nil
		},
	})
	if err := assertGroupAggs(ctxSingle, rlsPlan, name, "RLS_CustomABAC_Closure", wantABAC); err != nil {
		return err
	}
	rep.Queries = append(rep.Queries, timePlan(ctxSingle, rlsPlan, warmup, iters, name, "RLS_CustomABAC_Closure"))

	// 7. Sidecar group-count comparison
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	sidecarReq := collections.ColumnPhysicalQueryRequest{
		Kind:        collections.ColumnPhysicalQueryGroupCount,
		GroupColumn: "category",
		Predicates: []collections.ColumnPhysicalQueryPredicate{
			{Column: "tenant_id", Kind: collections.ColumnPhysicalQueryPredicateEqual, Value: targetTID},
		},
	}
	var scTotal time.Duration
	var scMin time.Duration = time.Duration(math.MaxInt64)
	var scRes collections.ColumnPhysicalQueryResult
	var scErr error
	for i := 0; i < warmup+iters; i++ {
		t0 := time.Now()
		scRes, scErr = col.RunColumnAnalyticalQuery(ctxSingle, sidecarReq)
		d := time.Since(t0)
		if scErr != nil {
			break
		}
		if i >= warmup {
			scTotal += d
			if d < scMin {
				scMin = d
			}
		}
	}
	if scErr != nil {
		rep.Queries = append(rep.Queries, queryResultRow{Dataset: name, Mode: "RLS_Sidecar_GroupCount", Err: scErr.Error()})
	} else {
		if err := assertSidecarGroups(scRes, name, "RLS_Sidecar_GroupCount", wantSingle); err != nil {
			return err
		}
		rep.Queries = append(rep.Queries, queryResultRow{
			Dataset:  name,
			Mode:     "RLS_Sidecar_GroupCount",
			Route:    string(scRes.Diagnostics.StorageSource),
			Rows:     len(scRes.Groups),
			DocsRead: sidecarDocsRead(scRes.Diagnostics),
			AvgMS:    float64(scTotal.Microseconds()) / float64(iters) / 1000.0,
			MinMS:    float64(scMin.Microseconds()) / 1000.0,
		})
	}

	// 8. Precompute expected per-category groups for all burst tenants (0..burstConc-1) and run
	// one untimed concurrent validation pass across all 3 burst modes before the timed bursts.
	wantByTenant := make([]map[string]eventAgg, burstConc)
	for w := 0; w < burstConc; w++ {
		wantByTenant[w] = expectedEventGroups(totalRows, map[int]bool{w: true}, nil)
	}
	if err := validateBurstConcurrent(burstConc, func(ctx context.Context, tid int) error {
		return assertGroupAggs(ctx, rlsPlan, name, fmt.Sprintf("burst_CountSum_t%04d", tid), wantByTenant[tid])
	}); err != nil {
		return err
	}
	if err := validateBurstConcurrent(burstConc, func(ctx context.Context, tid int) error {
		return assertCountOnlyGroups(ctx, rlsCountPlan, name, fmt.Sprintf("burst_CountOnly_t%04d", tid), wantByTenant[tid])
	}); err != nil {
		return err
	}
	if scErr == nil {
		if err := validateBurstConcurrent(burstConc, func(ctx context.Context, tid int) error {
			req := sidecarReq
			req.Predicates = []collections.ColumnPhysicalQueryPredicate{
				{Column: "tenant_id", Kind: collections.ColumnPhysicalQueryPredicateEqual, Value: formatTenant(tid)},
			}
			r, err := col.RunColumnAnalyticalQuery(ctx, req)
			if err != nil {
				return fmt.Errorf("%s/burst_Sidecar_t%04d: %w", name, tid, err)
			}
			return assertSidecarGroups(r, name, fmt.Sprintf("burst_Sidecar_t%04d", tid), wantByTenant[tid])
		}); err != nil {
			return err
		}
	}
	rep.Bursts = append(rep.Bursts, runBurst(name, "RLS_DefaultEq_CountSum", burstConc, 2, func(ctx context.Context, _ int) (string, int64, error) {
		r, err := rlsPlan.Execute(ctx)
		if err != nil {
			return "", 0, err
		}
		return string(r.Stats.Route), r.Stats.PrimaryDocsRead, nil
	}))
	rep.Bursts = append(rep.Bursts, runBurst(name, "RLS_CountOnly_QueryExecute", burstConc, 2, func(ctx context.Context, _ int) (string, int64, error) {
		r, err := rlsCountPlan.Execute(ctx)
		if err != nil {
			return "", 0, err
		}
		return string(r.Stats.Route), r.Stats.PrimaryDocsRead, nil
	}))
	if scErr == nil {
		rep.Bursts = append(rep.Bursts, runBurst(name, "RLS_Sidecar_GroupCount", burstConc, 2, func(ctx context.Context, _ int) (string, int64, error) {
			p, _ := collections.PrincipalFromContext(ctx)
			req := sidecarReq
			req.Predicates = []collections.ColumnPhysicalQueryPredicate{
				{Column: "tenant_id", Kind: collections.ColumnPhysicalQueryPredicateEqual, Value: p.TenantID},
			}
			r, err := col.RunColumnAnalyticalQuery(ctx, req)
			if err != nil {
				return "", 0, err
			}
			return string(r.Diagnostics.StorageSource), sidecarDocsRead(r.Diagnostics), nil
		}))
	}
	return nil
}

func runPurePartMetadataBench(rootDir string, warmup, iters int, rep *report) error {
	const name = "pure_tenant_parts_colonly"
	mgr, cleanup, err := openBenchDB(filepath.Join(rootDir, name))
	if err != nil {
		return err
	}
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			ColumnStore: baseColumnStoreConfig(collections.ColumnRetainedPayloadNone),
		},
	}); err != nil {
		return err
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		return err
	}
	// Flush 100 pure-tenant parts (1,000 rows each = 100,000 rows).
	const parts = 100
	const rowsPerPart = 1000
	for tIdx := 0; tIdx < parts; tIdx++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for s := 0; s < rowsPerPart; s++ {
			ids[s] = []byte(fmt.Sprintf("p_%04d_%05d", tIdx, s))
			docs[s] = makeEventJSON(tIdx, s)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			return err
		}
		if err := col.Flush(); err != nil {
			return err
		}
	}
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: targetTID})
	specs := []collections.ColumnMetadataAggSpec{
		{Op: collections.ColumnMetadataAggCountStar},
		{Op: collections.ColumnMetadataAggSum, Column: "amount"},
	}
	var wantSum int64
	for s := 0; s < rowsPerPart; s++ {
		_, _, _, amount, _, _ := makeEventFields(42, s)
		wantSum += amount
	}
	checkRes, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		return fmt.Errorf("%s verify: %w", name, err)
	}
	if len(checkRes.Values) != 2 || checkRes.Values[0].Int64 != rowsPerPart || checkRes.Values[1].Int64 != wantSum {
		return fmt.Errorf("%s verify mismatch: got=%+v, want count=%d sum=%d", name, checkRes.Values, rowsPerPart, wantSum)
	}
	var total time.Duration
	var minD time.Duration = time.Duration(math.MaxInt64)
	var last collections.ColumnMetadataAggResult
	for i := 0; i < warmup+iters; i++ {
		t0 := time.Now()
		res, err := col.QueryColumnMetadataAggregates(ctx, specs)
		d := time.Since(t0)
		if err != nil {
			rep.Queries = append(rep.Queries, queryResultRow{Dataset: name, Mode: "RLS_PurePart_AggMetadata", Err: err.Error()})
			return nil
		}
		last = res
		if i >= warmup {
			total += d
			if d < minD {
				minD = d
			}
		}
	}
	rep.Queries = append(rep.Queries, queryResultRow{
		Dataset:   name,
		Mode:      "RLS_PurePart_AggMetadata",
		Route:     "column_metadata_direct",
		Rows:      1,
		Examined:  last.RowsExamined,
		AvgMS:     float64(total.Microseconds()) / float64(iters) / 1000.0,
		MinMS:     float64(minD.Microseconds()) / 1000.0,
		ExtraNote: fmt.Sprintf("parts_scanned=%d", last.PartsScanned),
	})

	// Wave 2 W2-3: Compiled-query RLS global metadata aggregate (SELECT COUNT(*), SUM(amount)).
	compiledGlobalPlan, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: name,
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "cnt", Op: query.AggCountStar},
				{Name: "sum_amt", Op: query.AggSum, Expr: query.Field("amount")},
			},
		},
	}, query.QueryOptions{})
	if err != nil {
		return fmt.Errorf("%s compile global RLS plan: %w", name, err)
	}
	cgRes, err := compiledGlobalPlan.Execute(ctx)
	if err != nil {
		return fmt.Errorf("%s execute global RLS plan: %w", name, err)
	}
	if len(cgRes.Rows) != 1 || len(cgRes.Rows[0].Values) != 2 || cgRes.Rows[0].Values[0].I64 != rowsPerPart || cgRes.Rows[0].Values[1].I64 != wantSum {
		return fmt.Errorf("%s global RLS plan verify mismatch: rows=%+v, want count=%d sum=%d", name, cgRes.Rows, rowsPerPart, wantSum)
	}
	if cgRes.Stats.Route != query.RouteColumnarScan || cgRes.Stats.PrimaryDocsRead != 0 || cgRes.Stats.PartsTotal != 1 || cgRes.Stats.PartsPruned != 1 {
		return fmt.Errorf("%s global RLS plan did not activate metadata-direct path: stats=%+v", name, cgRes.Stats)
	}
	cgRow := timePlan(ctx, compiledGlobalPlan, warmup, iters, name, "RLS_PurePart_QueryExecute_Meta")
	cgRow.ExtraNote = fmt.Sprintf("parts_total=%d parts_pruned=%d", cgRes.Stats.PartsTotal, cgRes.Stats.PartsPruned)
	rep.Queries = append(rep.Queries, cgRow)
	return nil
}

func runCoveringCountBench(rootDir string, warmup, iters int, rep *report) error {
	const name = "covering_count_rowschema"
	mgr, cleanup, err := openBenchDB(filepath.Join(rootDir, name))
	if err != nil {
		return err
	}
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: name,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: collections.IndexValueString},
		},
		Options: collections.CollectionOptions{
			Engine:         collections.EngineRow,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			RowSchema: &collections.RowSchema{
				Columns: []collections.RowColumnDef{
					{Name: "id", Type: collections.RowColInt64, Nullable: false, PrimaryKey: true},
					{Name: "tenant_id", Type: collections.RowColString, Nullable: false},
					{Name: "amount", Type: collections.RowColInt64, Nullable: false},
				},
			},
		},
	}); err != nil {
		return err
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		return err
	}
	const rows = 60000
	const batch = 5000
	for start := 0; start < rows; start += batch {
		ids := make([][]byte, batch)
		vals := make([][]collections.RowValue, batch)
		for i := 0; i < batch; i++ {
			id := start + i
			ids[i] = []byte(fmt.Sprintf("r_%06d", id))
			vals[i] = []collections.RowValue{
				collections.RowInt64(int64(id)),
				collections.RowString(formatTenant(id % numTenants)),
				collections.RowInt64(int64(10 + id%100)),
			}
		}
		if _, err := col.InsertRowBatch(ids, vals); err != nil {
			return err
		}
	}
	if err := col.Flush(); err != nil {
		return err
	}
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: targetTID})
	const wantCovCount = int64(rows / numTenants)
	checkCov, err := col.CountDocuments(ctx, collections.DocumentFilter{}, collections.CountOptions{})
	if err != nil {
		return fmt.Errorf("%s verify: %w", name, err)
	}
	if checkCov.Count != wantCovCount {
		return fmt.Errorf("%s verify mismatch: got count=%d, want %d", name, checkCov.Count, wantCovCount)
	}
	var total time.Duration
	var minD time.Duration = time.Duration(math.MaxInt64)
	var last collections.CountResult
	for i := 0; i < warmup+iters; i++ {
		t0 := time.Now()
		res, err := col.CountDocuments(ctx, collections.DocumentFilter{}, collections.CountOptions{})
		d := time.Since(t0)
		if err != nil {
			rep.Queries = append(rep.Queries, queryResultRow{Dataset: name, Mode: "RLS_CoveringIndex_Count", Err: err.Error()})
			return nil
		}
		last = res
		if i >= warmup {
			total += d
			if d < minD {
				minD = d
			}
		}
	}
	rep.Queries = append(rep.Queries, queryResultRow{
		Dataset:   name,
		Mode:      "RLS_CoveringIndex_Count",
		Route:     fmt.Sprintf("covering=%t", last.Covering),
		Rows:      1,
		Examined:  last.IndexEntriesScanned,
		DocsRead:  last.PrimaryDocsRead,
		AvgMS:     float64(total.Microseconds()) / float64(iters) / 1000.0,
		MinMS:     float64(minD.Microseconds()) / 1000.0,
		ExtraNote: fmt.Sprintf("count=%d", last.Count),
	})
	return nil
}

func runJoinLookupBench(rootDir string, warmup, iters int, rep *report) error {
	const ds = "join_semijoin_rls"
	mgr, cleanup, err := openBenchDB(filepath.Join(rootDir, ds))
	if err != nil {
		return err
	}
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "orders_bench"}); err != nil {
		return err
	}
	ordersCol, err := mgr.OpenCollection("orders_bench")
	if err != nil {
		return err
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "accounts_bench",
		Options: collections.CollectionOptions{
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: collections.ColumnRetainedPayloadFull,
				Columns: []collections.ColumnStoreColumn{
					{Name: "acct_key", Path: "acct_key", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "tenant_id", Path: "tenant_id", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "tier", Path: "tier", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart, Dictionary: true},
				},
			},
		},
	}); err != nil {
		return err
	}
	acctsCol, err := mgr.OpenCollection("accounts_bench")
	if err != nil {
		return err
	}

	// Seed both authorized (targetTID, id%300 == 42) and unauthorized foreign
	// matches so the benchmark measures real match materialization and verifies
	// route equivalence outside the timed loop.
	const numOrders = 40
	oIDs := make([][]byte, numOrders)
	oDocs := make([][]byte, numOrders)
	wantPairs := make(map[string]int)
	for i := 0; i < numOrders; i++ {
		acctID := i * 101 // coprime to 300 so matches span tenants
		if i < 10 {
			acctID = i*numTenants + 42 // guaranteed authorized matches for targetTID
		}
		acctKey := fmt.Sprintf("acct_%05d", acctID)
		if acctID%numTenants == 42 {
			wantPairs[fmt.Sprintf("%d:%s", i, acctKey)]++
		}
		oIDs[i] = []byte(fmt.Sprintf("o_%03d", i))
		oDocs[i] = []byte(fmt.Sprintf(`{"seq":%d,"acct_key":%q}`, i, acctKey))
	}
	if _, err := ordersCol.InsertBatch(oIDs, oDocs); err != nil {
		return err
	}

	const numAccts = 100000
	const batch = 5000
	for start := 0; start < numAccts; start += batch {
		aIDs := make([][]byte, batch)
		aDocs := make([][]byte, batch)
		for i := 0; i < batch; i++ {
			id := start + i
			aIDs[i] = []byte(fmt.Sprintf("a_%06d", id))
			aDocs[i] = []byte(fmt.Sprintf(`{"acct_key":"acct_%05d","tenant_id":%q,"tier":"pro"}`, id, formatTenant(id%numTenants)))
		}
		if _, err := acctsCol.InsertBatch(aIDs, aDocs); err != nil {
			return err
		}
	}
	if err := acctsCol.Flush(); err != nil {
		return err
	}

	joinPlan := query.QueryPlan{
		CollectionName: "orders_bench",
		Lookup: &query.LookupSpec{
			ForeignCollection: "accounts_bench",
			LocalField:        "acct_key",
			ForeignField:      "acct_key",
			As:                "acct",
			JoinKind:          query.JoinInner,
			ForeignFields:     []string{"acct_key", "tier"},
		},
		PostProject: []query.NamedExpr{
			{Name: "seq", Expr: query.Field("seq")},
			{Name: "acct", Expr: query.Field("acct")},
		},
	}

	checkJoinPairs := func(label string, rows []query.Row) error {
		got := make(map[string]int, len(rows))
		extractObj := func(seq int64, obj query.Value) error {
			for i := 0; i+1 < len(obj.Elems); i += 2 {
				if obj.Elems[i].Kind == query.KindString && string(obj.Elems[i].Bytes) == "acct_key" {
					pair := fmt.Sprintf("%d:%s", seq, string(obj.Elems[i+1].Bytes))
					got[pair]++
					return nil
				}
			}
			return fmt.Errorf("%s: row seq=%d missing acct_key field", label, seq)
		}
		for _, r := range rows {
			if len(r.Values) < 2 {
				return fmt.Errorf("%s: expected 2 projected values, got %d", label, len(r.Values))
			}
			seq := r.Values[0].I64
			acct := r.Values[1]
			switch acct.Kind {
			case query.KindObject:
				if err := extractObj(seq, acct); err != nil {
					return err
				}
			case query.KindArray:
				if len(acct.Elems) == 0 {
					return fmt.Errorf("%s: row seq=%d returned empty acct array on INNER JOIN", label, seq)
				}
				for _, elem := range acct.Elems {
					if err := extractObj(seq, elem); err != nil {
						return err
					}
				}
			default:
				return fmt.Errorf("%s: row seq=%d unexpected acct kind=%v", label, seq, acct.Kind)
			}
		}
		if len(got) != len(wantPairs) {
			return fmt.Errorf("%s: got pairs=%v, want=%v", label, got, wantPairs)
		}
		for k, w := range wantPairs {
			if got[k] != w {
				return fmt.Errorf("%s: pair %q count=%d, want %d (got=%v)", label, k, got[k], w, got)
			}
		}
		return nil
	}

	acctsCol.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	cpRLS, err := query.Compile(ordersCol, mgr, joinPlan, query.QueryOptions{})
	if err != nil {
		return err
	}
	ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: targetTID})
	decRes, err := cpRLS.Execute(ctx)
	if err != nil {
		return err
	}
	if len(wantPairs) == 0 {
		return fmt.Errorf("join seed produced zero expected authorized matches")
	}
	if err := checkJoinPairs("join_declarative_rls", decRes.Rows); err != nil {
		return err
	}
	if decRes.Stats.PrimaryDocsRead != numOrders {
		return fmt.Errorf("%s/LookupSemiJoin_ColumnarRLS: PrimaryDocsRead=%d, want %d (0 foreign docs read)", ds, decRes.Stats.PrimaryDocsRead, numOrders)
	}
	rep.Queries = append(rep.Queries, timePlan(ctx, cpRLS, warmup, iters, ds, "LookupSemiJoin_ColumnarRLS"))

	acctsCol.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, p collections.Principal, doc []byte) (bool, error) {
			var m struct {
				TenantID string `json:"tenant_id"`
			}
			if err := json.Unmarshal(doc, &m); err != nil {
				return false, err
			}
			return m.TenantID == p.TenantID, nil
		},
	})
	opRes, err := cpRLS.Execute(ctx)
	if err != nil {
		return err
	}
	if err := checkJoinPairs("join_opaque_fallback", opRes.Rows); err != nil {
		return err
	}
	if opRes.Stats.PrimaryDocsRead <= numOrders {
		return fmt.Errorf("%s/LookupSemiJoin_OpaqueFallback: PrimaryDocsRead=%d, want > %d (foreign docs read on opaque fallback)", ds, opRes.Stats.PrimaryDocsRead, numOrders)
	}
	rep.Queries = append(rep.Queries, timePlan(ctx, cpRLS, warmup, iters, ds, "LookupSemiJoin_OpaqueFallback"))
	return nil
}

func main() {
	var (
		scaleRows = flag.Int("rows", 300000, "rows for interleaved/clustered/indexed datasets")
		scale1M   = flag.Int("rows-1m", 1000200, "rows for 1M clustered dataset (0 to skip)")
		warmup    = flag.Int("warmup", 2, "warmup iterations per query")
		iters     = flag.Int("iters", 8, "timed iterations per query")
		burstConc = flag.Int("burst-conc", 60, "concurrent tenants in Monday-morning burst")
		outPath   = flag.String("out", "", "optional JSON report output path")
		workDir   = flag.String("work-dir", "", "optional temp dir root (auto-cleaned if empty)")
	)
	flag.Parse()

	if *iters < 1 {
		fmt.Fprintf(os.Stderr, "invalid -iters=%d: must be >= 1\n", *iters)
		os.Exit(2)
	}
	if *warmup < 0 {
		fmt.Fprintf(os.Stderr, "invalid -warmup=%d: must be >= 0\n", *warmup)
		os.Exit(2)
	}
	if *scaleRows < numTenants {
		fmt.Fprintf(os.Stderr, "invalid -rows=%d: must be >= %d\n", *scaleRows, numTenants)
		os.Exit(2)
	}
	if *scale1M != 0 && *scale1M < numTenants {
		fmt.Fprintf(os.Stderr, "invalid -rows-1m=%d: must be 0 or >= %d\n", *scale1M, numTenants)
		os.Exit(2)
	}
	if *burstConc < 1 || *burstConc > numTenants {
		fmt.Fprintf(os.Stderr, "invalid -burst-conc=%d: must be between 1 and %d\n", *burstConc, numTenants)
		os.Exit(2)
	}

	root := *workDir
	cleanupRoot := false
	if root == "" {
		var err error
		root, err = os.MkdirTemp("", "treedb-rls-col-bench-*")
		if err != nil {
			panic(err)
		}
		cleanupRoot = true
	}
	if cleanupRoot {
		defer os.RemoveAll(root)
	}

	rep := report{
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		GoVersion: runtime.Version(),
		GOOS:      runtime.GOOS,
		GOARCH:    runtime.GOARCH,
		NumCPU:    runtime.NumCPU(),
		ScaleRows: *scaleRows,
		Scale1M:   *scale1M,
		BaselineRef: &baselineRef{
			Repo:        "tree-db/treedb",
			BaselineSHA: "079673ad373cd64ae139bf0639149b7d7bf366fa",
			PostSHA:     "371aa9a79e7bc1c4e3eaf12013792683c74e719d",
			Hardware:    "host171 (Intel Core Ultra 5 225F 10c, 30GiB RAM, NVMe, Go 1.26.0)",
			Notes:       "Wave 2 post-merge scorecard (treedb@371aa9a7, including #1250/#1244/#1246/#1248/#1247) compared against pre-sprint 079673ad and Wave 1 6de680df on host171.",
			Metrics: map[string]string{
				"mt_interleaved.RLS_DefaultEq_QueryExecute":  "21.528 ms (parallel_projected_scan, docs=1000)",
				"mt_clustered.RLS_DefaultEq_QueryExecute":    "21.072 ms (parallel_projected_scan, docs=1000)",
				"mt_1m_clustered.RLS_DefaultEq_QueryExecute": "87.003 ms (parallel_projected_scan, docs=3334)",
				"mt_1m_clustered.burst_60x2_DefaultEq":       "28491 ms (4.2 QPS, p50=13534 ms)",
				"mt_1m_clustered.burst_60x2_Sidecar":         "1218 ms (98.5 QPS, carryover GC)",
			},
		},
	}

	if err := runEventsDataset(root, "mt_interleaved", *scaleRows, false, false, *warmup, *iters, *burstConc, &rep); err != nil {
		panic(err)
	}
	if err := runEventsDataset(root, "mt_clustered", *scaleRows, true, false, *warmup, *iters, *burstConc, &rep); err != nil {
		panic(err)
	}
	if err := runEventsDataset(root, "mt_interleaved_idx", *scaleRows, false, true, *warmup, *iters, *burstConc, &rep); err != nil {
		panic(err)
	}
	if *scale1M > 0 {
		if err := runEventsDataset(root, "mt_1m_clustered", *scale1M, true, false, *warmup, *iters, *burstConc, &rep); err != nil {
			panic(err)
		}
	}
	if err := runPurePartMetadataBench(root, *warmup, *iters, &rep); err != nil {
		panic(err)
	}
	if err := runCoveringCountBench(root, *warmup, *iters, &rep); err != nil {
		panic(err)
	}
	if err := runJoinLookupBench(root, *warmup, *iters, &rep); err != nil {
		panic(err)
	}

	fmt.Println("\n=== QUERY RESULTS ===")
	fmt.Printf("%-26s %-28s %-24s %9s %9s %8s %8s %s\n", "DATASET", "MODE", "ROUTE", "AVG_MS", "MIN_MS", "EXAM", "DOCS", "NOTE/ERR")
	for _, r := range rep.Queries {
		note := r.ExtraNote
		if r.Err != "" {
			note = "ERR: " + r.Err
		}
		fmt.Printf("%-26s %-28s %-24s %9.3f %9.3f %8d %8d %s\n", r.Dataset, r.Mode, r.Route, r.AvgMS, r.MinMS, r.Examined, r.DocsRead, note)
	}

	fmt.Println("\n=== MONDAY-MORNING BURST RESULTS ===")
	fmt.Printf("%-26s %-28s %-24s %5s %8s %9s %10s %9s %9s %9s %4s\n", "DATASET", "MODE", "ROUTE", "Q", "DOCS", "WALL_MS", "QPS", "P50_MS", "P95_MS", "MAX_MS", "ERR")
	hasFailure := false
	for _, r := range rep.Queries {
		if r.Err != "" {
			hasFailure = true
		}
	}
	for _, b := range rep.Bursts {
		if b.Errors > 0 {
			hasFailure = true
		}
		fmt.Printf("%-26s %-28s %-24s %5d %8d %9.2f %10.1f %9.3f %9.3f %9.3f %4d\n", b.Dataset, b.Mode, b.Route, b.Queries, b.DocsRead, b.WallMS, b.QPS, b.P50MS, b.P95MS, b.MaxMS, b.Errors)
	}

	if *outPath != "" {
		buf, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			panic(err)
		}
		if err := os.WriteFile(*outPath, buf, 0o644); err != nil {
			panic(err)
		}
		fmt.Printf("\nWrote report to %s\n", *outPath)
	}
	if hasFailure {
		if cleanupRoot {
			_ = os.RemoveAll(root)
		}
		fmt.Fprintln(os.Stderr, "benchmark recorded one or more query or burst errors")
		os.Exit(1)
	}
}
