package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MonarchRyuzaki/bigcat"
	"github.com/MonarchRyuzaki/polykv/engine"
	"github.com/MonarchRyuzaki/polykv/engines/bitcask"
	ryuadapter "github.com/MonarchRyuzaki/polykv/engines/ryudb"
	"github.com/MonarchRyuzaki/polykv/internal/server"
	ryu "github.com/MonarchRyuzaki/ryu-db/pkg/ryudb"
)

func main() {
	port := flag.Int("port", 6380, "TCP port to listen on")
	engineName := flag.String("engine", "bitcask", "Storage engine backend: bitcask or ryudb")
	dataDir := flag.String("dir", "./data", "Directory to store engine files")

	// Bitcask (BigCat) options
	syncOnWrite := flag.Bool("sync", true, "[bitcask] fsync on every write batch")
	maxFileSize := flag.Int64("max-file-size", bigcat.DefaultMaxFileSize, "[bitcask] Max active .data segment size before rotation")
	compactInterval := flag.Duration("compact-interval", 5*time.Minute, "[bitcask] Background compaction interval (0 disables)")
	compactMinFiles := flag.Int("compact-min-files", 4, "[bitcask] Minimum sealed files before auto-compaction")
	compactDeadRatio := flag.Float64("compact-dead-ratio", 0.4, "[bitcask] Minimum dead-space ratio (0.0-1.0] before auto-compaction")

	// RyuDB options
	checkpointInterval := flag.Duration("checkpoint-interval", 30*time.Second, "[ryudb] Fuzzy WAL checkpoint interval (0 disables)")
	vacuumInterval := flag.Duration("vacuum-interval", 10*time.Second, "[ryudb] MVCC vacuum interval (0 disables)")

	flag.Parse()

	if err := validateEngineFlags(*engineName, flag.CommandLine); err != nil {
		log.Fatalf("Invalid CLI configuration: %v", err)
	}

	var (
		eng engine.Engine
		err error
	)

	switch *engineName {
	case "bitcask":
		eng, err = bitcask.Open(*dataDir,
			bigcat.WithSyncOnWrite(*syncOnWrite),
			bigcat.WithMaxFileSize(*maxFileSize),
			bigcat.WithAutoCompactInterval(*compactInterval),
			bigcat.WithCompactMinFiles(*compactMinFiles),
			bigcat.WithCompactDeadSpaceRatio(*compactDeadRatio),
		)
	case "ryudb":
		eng, err = ryuadapter.Open(*dataDir,
			ryu.WithCheckpointInterval(*checkpointInterval),
			ryu.WithVacuumInterval(*vacuumInterval),
		)
	default:
		eng, err = engine.Open(*engineName, *dataDir)
	}
	if err != nil {
		log.Fatalf("Failed to initialize engine %q: %v", *engineName, err)
	}

	_, hasTx := eng.(engine.Transactional)
	fmt.Printf(`
  ____        _       _  ____     __
 |  _ \ ___  | |_   _| |/ /\ \   / /
 | |_) / _ \ | | | | | ' /  \ \ / /
 |  __/ (_) || | |_| | . \   \ V /
 |_|   \___/ |_|\__, |_|\_\   \_/
                |___/
  Engine:       %s (ACID Tx: %v)
  Data Dir:     %s
  Listen Port:  %d
  Client:       redis-cli -p %d
----------------------------------------
`, eng.Name(), hasTx, *dataDir, *port, *port)

	srv := server.NewServer(eng, fmt.Sprintf("0.0.0.0:%d", *port))
	go func() {
		if err := srv.Start(); err != nil {
			log.Fatalf("Server error: %v", err)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	fmt.Println("\nShutting down PolyKV gracefully...")
	if err := srv.Stop(); err != nil {
		log.Printf("Shutdown error: %v", err)
	} else {
		fmt.Println("PolyKV shutdown complete.")
	}
}

var engineSpecificFlags = map[string]string{
	"sync":                "bitcask",
	"max-file-size":       "bitcask",
	"compact-interval":    "bitcask",
	"compact-min-files":   "bitcask",
	"compact-dead-ratio":  "bitcask",
	"checkpoint-interval": "ryudb",
	"vacuum-interval":     "ryudb",
}

func validateEngineFlags(engineName string, fs *flag.FlagSet) error {
	if engineName != "bitcask" && engineName != "ryudb" {
		return fmt.Errorf("unknown engine %q (expected bitcask or ryudb)", engineName)
	}

	var firstErr error
	fs.Visit(func(f *flag.Flag) {
		if firstErr != nil {
			return
		}
		if owner, restricted := engineSpecificFlags[f.Name]; restricted && owner != engineName {
			firstErr = fmt.Errorf("flag -%s is only supported when -engine=%s (active engine: %s)", f.Name, owner, engineName)
		}
	})
	return firstErr
}
