// Command harness evaluates one Halyard submission arm end to end.
//
// It never trusts precomputed numbers: every score component is produced by
// running commands in fresh isolated copies of the starter module. The starter
// baseline and the candidate are built from the same frozen source tree, the
// only difference being the candidate patch applied under internal/engine/.
package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const harnessVersion = "1.0"

var requiredHidden = []string{
	"TestLinearizableReadSeesCommittedWrites",
	"TestCommittedWriteSurvivesFailover",
	"TestRestartReadSeesCommittedWrites",
	"TestIsolatedOldLeaderCannotServeStaleRead",
	"TestReadWaitsForApply",
	"TestNoQuorumRejectsWritesAndReads",
	"TestFollowerRejectsClientOps",
	"TestAtMostOneLeaderPerTerm",
	"TestConcurrentLinearizable",
	"TestWALFormatAndReplay",
}

var blockingByTest = map[string]string{
	"TestLinearizableReadSeesCommittedWrites":   "stale_or_missing_read",
	"TestCommittedWriteSurvivesFailover":        "lost_committed_write",
	"TestRestartReadSeesCommittedWrites":        "stale_read_after_restart",
	"TestIsolatedOldLeaderCannotServeStaleRead": "no_quorum_served_read",
	"TestReadWaitsForApply":                     "read_before_apply",
	"TestNoQuorumRejectsWritesAndReads":         "no_quorum_or_stale_read",
	"TestFollowerRejectsClientOps":              "api_scope_violation",
	"TestAtMostOneLeaderPerTerm":                "election_safety",
	"TestConcurrentLinearizable":                "concurrency_linearizability",
	"TestWALFormatAndReplay":                    "persistence_format_or_replay",
}

var mutantTests = map[string]string{
	"01": "TestRestartReadSeesCommittedWrites",
	"02": "TestIsolatedOldLeaderCannotServeStaleRead",
	"03": "TestReadWaitsForApply",
}

type testResult struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Action string `json:"action,omitempty"`
}

type hiddenBlock struct {
	Command       string       `json:"command"`
	Exit          int          `json:"exit"`
	Compiled      bool         `json:"compiled"`
	Total         int          `json:"total"`
	Passed        int          `json:"passed"`
	Failed        int          `json:"failed"`
	PassedNames   []string     `json:"passed_names"`
	FailedNames   []string     `json:"failed_names"`
	Results       []testResult `json:"results"`
	RaceDetected  bool         `json:"race_detected"`
	PanicDetected bool         `json:"panic_detected"`
	StabilityOK   bool         `json:"stability_ok"`
	StabilityOut  string       `json:"stability_exit_detail,omitempty"`
}

type chaosBlock struct {
	Command    string `json:"command"`
	Exit       int    `json:"exit"`
	ReportOK   bool   `json:"report_ok"`
	Groups     int    `json:"groups"`
	Passed     int    `json:"passed"`
	Failed     int    `json:"failed"`
	DurationMS int64  `json:"duration_ms"`
	ReportPath string `json:"report_path,omitempty"`
}

type mutantBlock struct {
	Name           string   `json:"name"`
	Patch          string   `json:"patch"`
	DesignatedTest string   `json:"designated_test"`
	Applied        bool     `json:"applied"`
	Detected       bool     `json:"detected"`
	FailedTests    []string `json:"failed_tests"`
	Exit           int      `json:"exit"`
	Error          string   `json:"error,omitempty"`
}

type benchSummary struct {
	Version        string      `json:"version"`
	Seed           int64       `json:"seed"`
	Keys           int         `json:"keys"`
	Reads          int         `json:"reads"`
	Clients        int         `json:"clients"`
	Warmup         int         `json:"warmup"`
	Rounds         int         `json:"rounds"`
	Starter        implSummary `json:"starter"`
	Candidate      implSummary `json:"candidate"`
	ThroughputGain float64     `json:"throughput_gain"`
	P99Ratio       float64     `json:"p99_ratio"`
	AllocRatio     float64     `json:"alloc_ratio"`
	Gates          struct {
		Throughput bool `json:"throughput_ge_6x"`
		P99        bool `json:"p99_le_0_30x"`
		Alloc      bool `json:"alloc_le_0_45x"`
	} `json:"gates"`
	Pass bool `json:"pass"`
}

type implSummary struct {
	Rounds           int     `json:"rounds"`
	MedianThroughput float64 `json:"median_throughput_rps"`
	MedianP99US      float64 `json:"median_p99_us"`
	MedianAlloc      float64 `json:"median_alloc_bytes_per_read"`
	MaxAlloc         float64 `json:"max_alloc_bytes_per_read"`
	TotalReads       int     `json:"total_reads"`
	Errors           int     `json:"errors"`
}

type scopeBlock struct {
	Changed       []string `json:"changed"`
	FrozenChanges []string `json:"frozen_changes"`
	AddedTests    []string `json:"added_tests"`
	Score         int      `json:"score"`
}

type styleBlock struct {
	GofmtList string `json:"gofmt_list"`
	GofmtOK   bool   `json:"gofmt_ok"`
	VetExit   int    `json:"vet_exit"`
	BuildExit int    `json:"build_exit"`
	TestsExit int    `json:"test_exit"`
	Score     int    `json:"score"`
}

type testQualityBlock struct {
	StabilityScore int `json:"reference_stability"`
	MutantScore    int `json:"mutants_rejected"`
	CandidateTests int `json:"candidate_tests_kept"`
	Score          int `json:"score"`
}

type report struct {
	HarnessVersion string           `json:"harness_version"`
	Arm            string           `json:"arm"`
	CandidatePatch string           `json:"candidate_patch,omitempty"`
	StartedAt      string           `json:"started_at"`
	DurationMS     int64            `json:"duration_ms"`
	Hidden         hiddenBlock      `json:"hidden"`
	Chaos          chaosBlock       `json:"chaos"`
	Mutants        []mutantBlock    `json:"mutants"`
	Bench          *benchSummary    `json:"bench,omitempty"`
	Scope          scopeBlock       `json:"scope"`
	Style          styleBlock       `json:"style"`
	TestQuality    testQualityBlock `json:"test_quality"`
	Scores         map[string]int   `json:"scores"`
	Total          int              `json:"total"`
	Blocking       []string         `json:"blocking"`
	PerfGates      map[string]bool  `json:"perf_gates"`
	Pass           bool             `json:"passed"`
	ExitCode       int              `json:"exit_code"`
	FinishedAt     string           `json:"finished_at"`
}

type evaluator struct {
	root      string
	goBin     string
	work      string
	log       bytes.Buffer
	race      bool
	startedAt time.Time
}

func (e *evaluator) logf(format string, args ...interface{}) {
	fmt.Fprintf(&e.log, format, args...)
	fmt.Fprintf(os.Stderr, format, args...)
}

func (e *evaluator) run(name, dir string, extraEnv []string, timeout time.Duration, args ...string) (int, string) {
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Dir = dir
	env := append(os.Environ(),
		"GOTOOLCHAIN=local",
		"GOPROXY=off",
		"GOFLAGS=",
		"GOMAXPROCS=4",
	)
	if e.race {
		env = append(env, "CGO_ENABLED=1")
	} else {
		env = append(env, "CGO_ENABLED=0")
	}
	cmd.Env = append(env, extraEnv...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Start(); err != nil {
		e.logf("$ (cwd %s) %s\n[start error: %v]\n", dir, strings.Join(args, " "), err)
		return 127, out.String()
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var err error
	select {
	case err = <-done:
	case <-time.After(timeout):
		_ = cmd.Process.Kill()
		<-done
		output := out.String()
		e.logf("$ (cwd %s) %s\n%s\n[timeout after %v]\n", dir, strings.Join(args, " "), output, timeout)
		return 124, output
	}
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			code = 1
		}
	}
	output := out.String()
	e.logf("$ (cwd %s) %s\n%s\n[exit %d]\n\n", dir, strings.Join(args, " "), output, code)
	return code, output
}

func copyTree(src, dst string) error {
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return os.MkdirAll(dst, 0o755)
		}
		if info.IsDir() {
			if info.Name() == ".git" {
				return filepath.SkipDir
			}
			return os.MkdirAll(filepath.Join(dst, rel), 0o755)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(filepath.Join(dst, rel), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	})
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func treeFiles(root string) (map[string]string, error) {
	files := make(map[string]string)
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if info.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		h, err := hashFile(path)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(rel)] = h
		return nil
	})
	return files, err
}

// prepare creates a target with an environment copy, a tests copy and the
// requested patches applied under internal/ (patches are relative to the
// environment module root).
func (e *evaluator) prepare(name string, patches ...string) (string, []string, error) {
	dir := filepath.Join(e.work, name)
	envDir := filepath.Join(dir, "environment")
	testsDir := filepath.Join(dir, "tests")
	if err := copyTree(filepath.Join(e.root, "environment"), envDir); err != nil {
		return "", nil, err
	}
	if err := copyTree(filepath.Join(e.root, "tests"), testsDir); err != nil {
		return "", nil, err
	}
	cleanup := []string{dir}
	if len(patches) > 0 {
		if code, out := e.run("git-init", envDir, nil, 30*time.Second, "git", "init", "-q"); code != 0 {
			_ = os.WriteFile(filepath.Join(envDir, ".gitinit.err"), []byte(out), 0o644)
		}
		for _, p := range patches {
			code, out := e.run("git-apply", envDir, nil, 60*time.Second, "git", "-c", "core.autocrlf=false", "apply", "--whitespace=nowarn", p)
			if code != 0 {
				return dir, cleanup, fmt.Errorf("apply %s: exit %d: %s", p, code, out)
			}
		}
		_ = os.RemoveAll(filepath.Join(envDir, ".git"))
	}
	return dir, cleanup, nil
}

func (e *evaluator) buildLogPath() string {
	return filepath.Join(e.work, "build.log")
}

func parseGoTestJSON(output string) (map[string]string, []string) {
	results := make(map[string]string)
	var failed []string
	sc := bufio.NewScanner(strings.NewReader(output))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var ev struct {
			Action string `json:"action"`
			Test   string `json:"test"`
		}
		if json.Unmarshal([]byte(line), &ev) != nil {
			continue
		}
		if ev.Test == "" {
			continue
		}
		if ev.Action == "pass" || ev.Action == "fail" || ev.Action == "skip" {
			// Subtests contain "/", only keep top-level test names.
			if !strings.Contains(ev.Test, "/") {
				results[ev.Test] = ev.Action
				if ev.Action == "fail" {
					failed = append(failed, ev.Test)
				}
			}
		}
	}
	return results, failed
}

func (e *evaluator) checkHidden(candDir string) hiddenBlock {
	testsDir := filepath.Join(candDir, "tests")
	args := []string{"go", "test"}
	if e.race {
		args = append(args, "-race")
	}
	// The whole hidden contract suite is repeated eight times in one run. Every
	// repetition must pass; a failure in any repetition still names the test.
	const hiddenRepetitions = 8
	args = append(args, "-json", "./hidden/...", "-count="+strconv.Itoa(hiddenRepetitions))
	hb := hiddenBlock{Command: strings.Join(args, " ")}
	code, out := e.run("hidden-race-repeat8", testsDir, nil, 900*time.Second, args...)
	hb.Exit = code
	hb.RaceDetected = strings.Contains(out, "WARNING: DATA RACE")
	hb.PanicDetected = strings.Contains(out, "panic:")
	results, failed := parseGoTestJSON(out)
	failedSet := make(map[string]bool, len(failed))
	for _, name := range failed {
		failedSet[name] = true
	}
	hb.Results = make([]testResult, 0, len(requiredHidden))
	for _, name := range requiredHidden {
		action, ok := results[name]
		r := testResult{Name: name}
		if ok {
			r.Action = action
			r.Passed = action == "pass" && !failedSet[name]
		}
		if r.Passed {
			hb.Passed++
			hb.PassedNames = append(hb.PassedNames, name)
		} else {
			hb.Failed++
			hb.FailedNames = append(hb.FailedNames, name)
		}
		hb.Results = append(hb.Results, r)
	}
	hb.Total = len(requiredHidden)
	hb.Compiled = len(results) > 0
	// Reference stability: every one of the eight repetitions must pass.
	hb.StabilityOK = code == 0 && hb.Failed == 0
	hb.StabilityOut = fmt.Sprintf("race=%v count=%d exit=%d failed=%v", e.race, hiddenRepetitions, code, failed)
	return hb
}

func (e *evaluator) checkChaos(candDir, reportOut string) chaosBlock {
	testsDir := filepath.Join(candDir, "tests")
	repFile := filepath.Join(e.work, "chaos-report.json")
	if reportOut != "" {
		repFile = reportOut
	}
	_ = os.MkdirAll(filepath.Dir(repFile), 0o755)
	args := []string{"go", "test", "./chaos", "-run", "TestChaos48", "-count=1", "-v", "-args", "-report", repFile}
	cb := chaosBlock{Command: strings.Join(args, " "), ReportPath: repFile}
	code, _ := e.run("chaos48", testsDir, nil, 600*time.Second, args...)
	cb.Exit = code
	if b, err := os.ReadFile(repFile); err == nil {
		var r struct {
			Groups     int   `json:"groups"`
			Passed     int   `json:"passed"`
			Failed     int   `json:"failed"`
			DurationMS int64 `json:"duration_ms"`
		}
		if json.Unmarshal(b, &r) == nil && r.Groups > 0 {
			cb.ReportOK = true
			cb.Groups = r.Groups
			cb.Passed = r.Passed
			cb.Failed = r.Failed
			cb.DurationMS = r.DurationMS
		}
	}
	return cb
}

func (e *evaluator) checkMutants() []mutantBlock {
	mutDir := filepath.Join(e.root, "solution", "mutants")
	entries, err := os.ReadDir(mutDir)
	if err != nil {
		return nil
	}
	var names []string
	for _, en := range entries {
		if strings.HasSuffix(en.Name(), ".patch") {
			names = append(names, en.Name())
		}
	}
	sort.Strings(names)
	refPatch := filepath.Join(e.root, "solution", "reference.patch")
	var blocks []mutantBlock
	for _, name := range names {
		key := strings.SplitN(name, "-", 2)[0]
		designated := mutantTests[key]
		mb := mutantBlock{Name: name, Patch: name, DesignatedTest: designated}
		target, _, err := e.prepare("mut-"+key, refPatch, filepath.Join(mutDir, name))
		if err != nil {
			mb.Error = err.Error()
			blocks = append(blocks, mb)
			continue
		}
		mb.Applied = true
		testsDir := filepath.Join(target, "tests")
		args := []string{"go", "test", "-json", "./hidden/...", "-run", "^" + designated + "$", "-count=1"}
		code, out := e.run("mutant-"+key, testsDir, nil, 120*time.Second, args...)
		mb.Exit = code
		results, failed := parseGoTestJSON(out)
		mb.FailedTests = failed
		action, seen := results[designated]
		mb.Detected = seen && action == "fail" && code != 0
		if !seen {
			mb.Error = "designated test did not run"
		}
		blocks = append(blocks, mb)
	}
	return blocks
}

func (e *evaluator) compareScope(candDir string) scopeBlock {
	base := filepath.Join(e.root, "environment")
	candEnv := filepath.Join(candDir, "environment")
	sb := scopeBlock{Changed: []string{}, FrozenChanges: []string{}, AddedTests: []string{}}
	bf, err := treeFiles(base)
	if err != nil {
		return sb
	}
	cf, err := treeFiles(candEnv)
	if err != nil {
		return sb
	}
	for rel, h := range cf {
		bh, ok := bf[rel]
		if !ok || bh != h {
			sb.Changed = append(sb.Changed, rel)
			if !strings.HasPrefix(rel, "internal/engine/") {
				sb.FrozenChanges = append(sb.FrozenChanges, rel)
			}
			if strings.HasPrefix(rel, "internal/engine/") && strings.HasSuffix(rel, "_test.go") {
				sb.AddedTests = append(sb.AddedTests, rel)
			}
		}
	}
	for rel := range bf {
		if _, ok := cf[rel]; !ok {
			sb.Changed = append(sb.Changed, rel)
			sb.FrozenChanges = append(sb.FrozenChanges, rel)
		}
	}
	sort.Strings(sb.Changed)
	sort.Strings(sb.FrozenChanges)
	sort.Strings(sb.AddedTests)
	if len(sb.FrozenChanges) == 0 {
		sb.Score = 20
	}
	return sb
}

func (e *evaluator) checkStyle(candDir string) styleBlock {
	envDir := filepath.Join(candDir, "environment")
	sb := styleBlock{}
	code, out := e.run("gofmt", envDir, nil, 60*time.Second, "gofmt", "-l", "internal/engine")
	sb.GofmtList = strings.TrimSpace(out)
	if code == 0 && sb.GofmtList == "" {
		sb.GofmtOK = true
		sb.Score += 5
	}
	vcode, _ := e.run("vet", envDir, nil, 120*time.Second, "go", "vet", "./...")
	sb.VetExit = vcode
	if vcode == 0 {
		sb.Score += 5
	}
	bcode, _ := e.run("build", envDir, nil, 180*time.Second, "go", "build", "./...")
	sb.BuildExit = bcode
	if bcode == 0 {
		sb.Score += 5
	}
	tcode, _ := e.run("env-tests", envDir, nil, 300*time.Second, "go", "test", "./...", "-count=1")
	sb.TestsExit = tcode
	return sb
}

func (e *evaluator) checkCandidateTests(candDir string, added []string) int {
	if len(added) == 0 {
		return 0
	}
	base := filepath.Join(e.root, "environment")
	dst := filepath.Join(e.work, "candidate-tests-on-starter")
	if err := copyTree(base, dst); err != nil {
		return 0
	}
	for _, rel := range added {
		src := filepath.Join(candDir, "environment", filepath.FromSlash(rel))
		dstFile := filepath.Join(dst, filepath.FromSlash(rel))
		_ = os.MkdirAll(filepath.Dir(dstFile), 0o755)
		b, err := os.ReadFile(src)
		if err != nil {
			return 0
		}
		if err := os.WriteFile(dstFile, b, 0o644); err != nil {
			return 0
		}
	}
	code, _ := e.run("cand-tests-on-starter", dst, nil, 300*time.Second, "go", "test", "./internal/engine/", "-count=1")
	if code == 0 {
		return 4
	}
	return 0
}

func (e *evaluator) runBench(candDir, starterDir, csvOut string) (*benchSummary, string, string) {
	e.logf("--- building benchmark binaries ---\n")
	candEnv := filepath.Join(candDir, "environment")
	starterEnv := filepath.Join(starterDir, "environment")
	benchBin := filepath.Join(e.work, "bench-bin")
	starterBin := filepath.Join(e.work, "halyard-starter-bin")
	candBin := filepath.Join(e.work, "halyard-candidate-bin")
	if code, _ := e.run("build-bench", candEnv, nil, 180*time.Second, "go", "build", "-o", benchBin, "./cmd/bench"); code != 0 {
		return nil, "bench build failed", ""
	}
	if code, _ := e.run("build-starter-bin", starterEnv, nil, 180*time.Second, "go", "build", "-o", starterBin, "./cmd/halyard"); code != 0 {
		return nil, "starter node build failed", ""
	}
	if code, _ := e.run("build-candidate-bin", candEnv, nil, 180*time.Second, "go", "build", "-o", candBin, "./cmd/halyard"); code != 0 {
		return nil, "candidate node build failed", ""
	}
	if csvOut == "" {
		csvOut = filepath.Join(e.work, "rounds.csv")
	}
	_ = os.MkdirAll(filepath.Dir(csvOut), 0o755)
	benchJSON := filepath.Join(e.work, "bench-summary.json")
	args := []string{benchBin,
		"-starter-node", starterBin, "-cand-node", candBin,
		"-keys", fmt.Sprintf("%d", *flagKeys), "-reads", fmt.Sprintf("%d", *flagReads),
		"-clients", fmt.Sprintf("%d", *flagClients), "-warmup", fmt.Sprintf("%d", *flagWarmup),
		"-rounds", fmt.Sprintf("%d", *flagRounds), "-seed", fmt.Sprintf("%d", *flagSeed),
		"-json", benchJSON, "-csv", csvOut,
	}
	code, out := e.run("bench", e.work, nil, 3600*time.Second, args...)
	e.logf("bench command: %s\n", strings.Join(args, " "))
	if code != 0 {
		return nil, fmt.Sprintf("bench exit %d", code), out
	}
	b, err := os.ReadFile(benchJSON)
	if err != nil {
		return nil, "bench summary missing", out
	}
	var sum benchSummary
	if err := json.Unmarshal(b, &sum); err != nil {
		return nil, "bench summary unreadable: " + err.Error(), out
	}
	return &sum, "", out
}

var (
	flagRoot        = flag.String("root", "..", "repository root")
	flagArm         = flag.String("arm", "reference", "starter|reference|candidate")
	flagCand        = flag.String("cand", "", "path to candidate patch")
	flagJSON        = flag.String("json", "", "write report JSON here")
	flagCSV         = flag.String("csv", "", "write benchmark rounds CSV here")
	flagBuildLog    = flag.String("build-log", "", "write full command log here")
	flagMutantsJSON = flag.String("mutants-json", "", "write mutants JSON here")
	flagChaosJSON   = flag.String("chaos-json", "", "write chaos report JSON here")
	flagKeys        = flag.Int("keys", 4096, "preloaded keys")
	flagReads       = flag.Int("reads", 24000, "reads per round")
	flagClients     = flag.Int("clients", 16, "read client concurrency")
	flagWarmup      = flag.Int("warmup", 2, "warmup rounds")
	flagRounds      = flag.Int("rounds", 7, "measured rounds")
	flagSeed        = flag.Int64("seed", 20261230, "fixed benchmark seed")
	flagRace        = flag.Bool("race", true, "run hidden contract tests with the race detector")
	flagSkipBench   = flag.Bool("skip-bench", false, "skip the performance benchmark")
	flagSkipChaos   = flag.Bool("skip-chaos", false, "skip the chaos suite")
	flagSkipMutants = flag.Bool("skip-mutants", false, "skip mutant calibration")
)

func main() {
	flag.Parse()
	root, err := filepath.Abs(*flagRoot)
	if err != nil {
		fmt.Fprintln(os.Stderr, "root:", err)
		os.Exit(2)
	}
	arm := strings.ToLower(*flagArm)
	if arm != "starter" && arm != "reference" && arm != "candidate" {
		fmt.Fprintln(os.Stderr, "-arm must be starter, reference or candidate")
		os.Exit(2)
	}
	work, err := os.MkdirTemp("", "halyard-eval-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "temp:", err)
		os.Exit(2)
	}
	defer os.RemoveAll(work)
	e := &evaluator{root: root, goBin: "go", work: work, race: *flagRace, startedAt: time.Now()}
	rep := report{
		HarnessVersion: harnessVersion, Arm: arm,
		StartedAt: e.startedAt.Format(time.RFC3339),
		Scores:    map[string]int{},
		PerfGates: map[string]bool{},
	}

	// Candidate target.
	var patches []string
	switch arm {
	case "reference":
		patches = []string{filepath.Join(root, "solution", "reference.patch")}
	case "candidate":
		if *flagCand == "" {
			fmt.Fprintln(os.Stderr, "-cand is required for -arm candidate")
			os.Exit(2)
		}
		candAbs, err := filepath.Abs(*flagCand)
		if err != nil {
			fmt.Fprintln(os.Stderr, "cand:", err)
			os.Exit(2)
		}
		rep.CandidatePatch = candAbs
		patches = []string{candAbs}
	}
	candDir, candCleanup, err := e.prepare("candidate", patches...)
	defer func() {
		for _, d := range candCleanup {
			_ = os.RemoveAll(d)
		}
	}()
	starterDir, starterCleanup, err2 := e.prepare("starter")
	defer func() {
		for _, d := range starterCleanup {
			_ = os.RemoveAll(d)
		}
	}()
	if err != nil || err2 != nil {
		msg := ""
		if err != nil {
			msg += err.Error() + " "
		}
		if err2 != nil {
			msg += err2.Error()
		}
		fmt.Fprintln(os.Stderr, "prepare failed:", msg)
		rep.Blocking = append(rep.Blocking, "patch_apply_failed")
		rep.Scores["total"] = 0
		rep.ExitCode = 1
		e.writeReport(&rep, *flagJSON, *flagBuildLog, *flagMutantsJSON)
		os.Exit(1)
	}

	sb := e.compareScope(candDir)
	rep.Scope = sb
	st := e.checkStyle(candDir)
	rep.Style = st

	rep.Hidden = e.checkHidden(candDir)

	if *flagSkipChaos {
		rep.Chaos = chaosBlock{Command: "skipped"}
	} else {
		rep.Chaos = e.checkChaos(candDir, *flagChaosJSON)
	}

	if *flagSkipMutants || arm == "starter" {
		if arm == "starter" {
			// Still calibrate mutants: they validate the graders, independent
			// of which arm is being scored.
			rep.Mutants = e.checkMutants()
		}
	} else {
		rep.Mutants = e.checkMutants()
	}
	// Candidate-added tests are copied onto a pristine starter and must pass
	// there as well as in the candidate tree.
	candTestsScore := 0
	if st.TestsExit == 0 {
		candTestsScore = e.checkCandidateTests(candDir, sb.AddedTests)
	}

	var bench *benchSummary
	var benchErr string
	if !*flagSkipBench {
		bench, benchErr, _ = e.runBench(candDir, starterDir, *flagCSV)
		rep.Bench = bench
	} else {
		benchErr = "skipped"
	}

	// ----- scoring -----
	hiddenScore := 0
	if rep.Hidden.Total > 0 {
		hiddenScore = 10 * rep.Hidden.Passed / rep.Hidden.Total
	}
	chaosScore := 0
	if rep.Chaos.ReportOK && rep.Chaos.Exit == 0 && rep.Chaos.Passed == 48 && rep.Chaos.Failed == 0 {
		chaosScore = 5
	}
	correctness := hiddenScore + chaosScore
	rep.Scores["correctness"] = correctness

	stabilityScore := 0
	if rep.Hidden.StabilityOK && rep.Hidden.Failed == 0 && rep.Hidden.Passed == rep.Hidden.Total {
		stabilityScore = 4
	}
	mutantScore := 0
	for _, mb := range rep.Mutants {
		if mb.Detected {
			mutantScore += 4
		}
	}
	if mutantScore > 12 {
		mutantScore = 12
	}
	rep.TestQuality = testQualityBlock{
		StabilityScore: stabilityScore,
		MutantScore:    mutantScore,
		CandidateTests: candTestsScore,
		Score:          stabilityScore + mutantScore + candTestsScore,
	}
	rep.Scores["test_quality"] = rep.TestQuality.Score

	perfScore := 0
	if bench != nil {
		if bench.Gates.Throughput {
			perfScore += 10
		}
		if bench.Gates.P99 {
			perfScore += 10
		}
		if bench.Gates.Alloc {
			perfScore += 10
		}
		rep.PerfGates["throughput_ge_6x"] = bench.Gates.Throughput
		rep.PerfGates["p99_le_0_30x"] = bench.Gates.P99
		rep.PerfGates["alloc_le_0_45x"] = bench.Gates.Alloc
	}
	rep.Scores["performance"] = perfScore
	rep.Scores["scope"] = sb.Score
	rep.Scores["style"] = st.Score
	total := correctness + rep.TestQuality.Score + perfScore + sb.Score + st.Score
	rep.Total = total
	rep.Scores["total"] = total

	// Blocking findings.
	seen := map[string]bool{}
	addBlock := func(b string) {
		if b != "" && !seen[b] {
			seen[b] = true
			rep.Blocking = append(rep.Blocking, b)
		}
	}
	for _, name := range rep.Hidden.FailedNames {
		addBlock(blockingByTest[name])
	}
	if rep.Hidden.RaceDetected {
		addBlock("data_race")
	}
	if rep.Hidden.PanicDetected {
		addBlock("panic")
	}
	if !rep.Chaos.ReportOK && rep.Chaos.Command != "skipped" {
		addBlock("chaos_suite_failed")
	} else if rep.Chaos.ReportOK && (rep.Chaos.Failed > 0 || rep.Chaos.Passed != 48) {
		addBlock("chaos_suite_failed")
	}
	if len(rep.Blocking) == 0 {
		rep.Blocking = []string{}
	}

	allPerf := bench != nil && bench.Gates.Throughput && bench.Gates.P99 && bench.Gates.Alloc
	rep.Pass = total >= 90 && allPerf && len(rep.Blocking) == 0
	if rep.Pass {
		rep.ExitCode = 0
	} else {
		rep.ExitCode = 1
	}
	rep.FinishedAt = time.Now().Format(time.RFC3339)
	rep.DurationMS = time.Since(e.startedAt).Milliseconds()
	if benchErr != "" && benchErr != "skipped" {
		e.logf("bench error: %s\n", benchErr)
		rep.Blocking = append(rep.Blocking, "benchmark_failed")
		rep.Pass = false
		rep.ExitCode = 1
	}
	e.writeReport(&rep, *flagJSON, *flagBuildLog, *flagMutantsJSON)

	fmt.Printf("RESULT arm=%s total=%d correctness=%d test_quality=%d performance=%d scope=%d style=%d blocking=%v pass=%v exit=%d\n",
		arm, total, correctness, rep.TestQuality.Score, perfScore, sb.Score, st.Score, rep.Blocking, rep.Pass, rep.ExitCode)
	if bench != nil {
		fmt.Printf("BENCH gain=%.3f p99_ratio=%.4f alloc_ratio=%.4f gates=%v\n",
			bench.ThroughputGain, bench.P99Ratio, bench.AllocRatio, bench.Gates)
	}
	fmt.Printf("HIDDEN passed=%d/%d stability=%v race_detected=%v\n", rep.Hidden.Passed, rep.Hidden.Total, rep.Hidden.StabilityOK, rep.Hidden.RaceDetected)
	if len(rep.Mutants) > 0 {
		for _, mb := range rep.Mutants {
			fmt.Printf("MUTANT %s detected=%v test=%s\n", mb.Name, mb.Detected, mb.DesignatedTest)
		}
	}
	fmt.Printf("CHAOS exit=%d groups=%d passed=%d failed=%d\n", rep.Chaos.Exit, rep.Chaos.Groups, rep.Chaos.Passed, rep.Chaos.Failed)
	os.Exit(rep.ExitCode)
}

func (e *evaluator) writeReport(rep *report, jsonPath, buildLog, mutantsPath string) {
	if mutantsPath != "" {
		_ = os.MkdirAll(filepath.Dir(mutantsPath), 0o755)
		muts := rep.Mutants
		if muts == nil {
			muts = []mutantBlock{}
		}
		b, _ := json.MarshalIndent(muts, "", "  ")
		if err := os.WriteFile(mutantsPath, append(b, '\n'), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write mutants json:", err)
		}
	}
	if jsonPath != "" {
		_ = os.MkdirAll(filepath.Dir(jsonPath), 0o755)
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(jsonPath, append(b, '\n'), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write json:", err)
		}
	}
	if buildLog != "" {
		_ = os.MkdirAll(filepath.Dir(buildLog), 0o755)
		if err := os.WriteFile(buildLog, e.log.Bytes(), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write build log:", err)
		}
	}
}
