// Command benchcount compares two versions of the module by the processor instructions their benchmarks execute.
//
//	benchcount count -old dir -new dir -shard 0 -shards 4 > shard-0.json
//	benchcount report -shards 4 shard-*.json > comment.md
//
// Instructions are counted under Valgrind, so results don't depend on how busy the machine is or where code lands in memory.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "benchcount:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: benchcount count|report [flags]")
	}

	flags := flag.NewFlagSet(args[0], flag.ExitOnError)
	shards := flags.Int("shards", 1, "number of shards")

	switch args[0] {
	case "count":
		oldDir := flags.String("old", "", "directory of the old version")
		newDir := flags.String("new", "", "directory of the new version")
		shard := flags.Int("shard", 0, "index of this shard")
		_ = flags.Parse(args[1:])

		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()

		results, err := compare(ctx, *oldDir, *newDir, *shard, *shards, runtime.NumCPU())
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(results)
	case "report":
		oldName := flags.String("old", "old", "name of the old version")
		newName := flags.String("new", "new", "name of the new version")
		_ = flags.Parse(args[1:])

		var results []result
		for _, name := range flags.Args() {
			data, err := os.ReadFile(name) //nolint:gosec // The caller names the files to read.
			if err != nil {
				return err
			}
			var part []result
			if err := json.Unmarshal(data, &part); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			results = append(results, part...)
		}
		_, err := io.WriteString(out, render(*oldName, *newName, results, flags.NArg() == *shards))
		return err
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}
