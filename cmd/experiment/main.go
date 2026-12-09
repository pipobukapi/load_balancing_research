package main

import (
	"context"
	"flag"
	"fmt"
	"load-balancing-research/internal/experiment"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	var o experiment.Options
	flag.StringVar(&o.ConfigPath, "config", "configs/baseline.json", "configuration")
	flag.StringVar(&o.Output, "output", "results/raw", "output root")
	flag.StringVar(&o.Series, "series", "", "series ID")
	flag.IntVar(&o.Repetitions, "repetitions", 0, "override repetitions (0 uses config)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if e := experiment.Run(ctx, o); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
