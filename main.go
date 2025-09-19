package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// Command (Tidak ada perubahan)
type Command struct {
	Op    string `json:"op,omitempty"`
	Key   string `json:"key,omitempty"`
	Value string `json:"value,omitempty"`
}

// FSM (Tidak ada perubahan)
type fsm struct {
	mu   sync.RWMutex
	data map[string]string
}

func NewFSM() *fsm { return &fsm{data: make(map[string]string)} }
func (f *fsm) Get(key string) (string, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	val, ok := f.data[key]
	return val, ok
}
func (f *fsm) Apply(logEntry *raft.Log) interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	var cmd Command
	if err := json.Unmarshal(logEntry.Data, &cmd); err != nil {
		panic(fmt.Sprintf("failed to unmarshal command: %s", err.Error()))
	}
	switch cmd.Op {
	case "set":
		f.data[cmd.Key] = cmd.Value
		return nil
	case "delete":
		delete(f.data, cmd.Key)
		return nil
	default:
		panic(fmt.Sprintf("unrecognized command op: %s", cmd.Op))
	}
}
func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	o := make(map[string]string)
	for k, v := range f.data {
		o[k] = v
	}
	return &fsmSnapshot{store: o}, nil
}
func (f *fsm) Restore(rc io.ReadCloser) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	o := make(map[string]string)
	if err := json.NewDecoder(rc).Decode(&o); err != nil {
		return err
	}
	f.data = o
	return nil
}

type fsmSnapshot struct{ store map[string]string }

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	err := func() error {
		b, err := json.Marshal(s.store)
		if err != nil {
			return err
		}
		if _, err := sink.Write(b); err != nil {
			return err
		}
		return sink.Close()
	}()
	if err != nil {
		sink.Cancel()
	}
	return err
}
func (s *fsmSnapshot) Release() {}

// Node (Tidak ada perubahan pada struct)
type Node struct {
	raft      *raft.Raft
	fsm       *fsm
	nodeID    string
	transport raft.Transport
}

// NewNode (Tidak ada perubahan)
func NewNode(nodeID, raftAddr, raftDir string, enableSingle bool) (*Node, error) {
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(nodeID)
	addr, err := net.ResolveTCPAddr("tcp", raftAddr)
	if err != nil {
		return nil, err
	}
	transport, err := raft.NewTCPTransport(raftAddr, addr, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return nil, err
	}
	snapshots, err := raft.NewFileSnapshotStore(raftDir, 2, os.Stderr)
	if err != nil {
		return nil, err
	}
	logStore := raft.NewInmemStore()
	stableStore := raft.NewInmemStore()
	fsm := NewFSM()
	r, err := raft.NewRaft(config, fsm, logStore, stableStore, snapshots, transport)
	if err != nil {
		return nil, err
	}
	if enableSingle {
		configuration := raft.Configuration{
			Servers: []raft.Server{
				{
					ID:      config.LocalID,
					Address: transport.LocalAddr(),
				},
			},
		}
		r.BootstrapCluster(configuration)
	}
	return &Node{
		raft:      r,
		fsm:       fsm,
		nodeID:    nodeID,
		transport: transport,
	}, nil
}

// Apply (Tidak ada perubahan)
func (n *Node) Apply(cmd Command) (raft.ApplyFuture, error) {
	if n.raft.State() != raft.Leader {
		return nil, fmt.Errorf("bukan leader")
	}
	b, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	return n.raft.Apply(b, 500*time.Millisecond), nil
}

// PERUBAHAN: Hapus fungsi `Join` dan ganti dengan `AddPeer`.
// Fungsi ini harus dipanggil PADA NODE LEADER.
func (n *Node) AddPeer(peerID raft.ServerID, peerAddress string) error {
	log.Printf("Menerima permintaan untuk menambahkan peer %s di %s", peerID, peerAddress)

	configFuture := n.raft.GetConfiguration()
	if err := configFuture.Error(); err != nil {
		log.Printf("Gagal mendapatkan konfigurasi: %v", err)
		return err
	}

	for _, srv := range configFuture.Configuration().Servers {
		if srv.ID == peerID || srv.Address == raft.ServerAddress(peerAddress) {
			log.Printf("Peer %s (%s) sudah menjadi bagian dari cluster", peerID, peerAddress)
			return nil
		}
	}

	addVoterFuture := n.raft.AddVoter(peerID, raft.ServerAddress(peerAddress), 0, 0)
	if err := addVoterFuture.Error(); err != nil {
		return fmt.Errorf("gagal menambahkan voter %s di %s: %s", peerID, peerAddress, err)
	}

	log.Printf("Peer %s di %s berhasil ditambahkan ke cluster", peerID, peerAddress)
	return nil
}

// Main Driver
func main() {
	nodesConfig := map[string]string{
		"node1": "127.0.0.1:7001",
		"node2": "127.0.0.1:7002",
		"node3": "127.0.0.1:7003",
	}

	var nodes []*Node

	for nodeID := range nodesConfig {
		raftDir := filepath.Join("data", nodeID)
		os.RemoveAll(raftDir)
		if err := os.MkdirAll(raftDir, 0700); err != nil {
			log.Fatalf("Gagal membuat direktori raft: %v", err)
		}
	}

	for nodeID, raftAddr := range nodesConfig {
		isFirstNode := (nodeID == "node1")
		node, err := NewNode(nodeID, raftAddr, filepath.Join("data", nodeID), isFirstNode)
		if err != nil {
			log.Fatalf("Gagal membuat node %s: %v", nodeID, err)
		}
		nodes = append(nodes, node)
		log.Printf("Memulai node: %s di %s", nodeID, raftAddr)
	}

	// PERUBAHAN: Logika untuk join cluster
	log.Println("Menunggu node pertama menjadi leader...")
	time.Sleep(3 * time.Second) // Beri waktu yang cukup untuk pemilihan leader pertama

	leaderNode := nodes[0] // Kita tahu node1 adalah leader pertama karena di-bootstrap

	// Panggil AddPeer PADA LEADER untuk menambahkan node lain
	if err := leaderNode.AddPeer(raft.ServerID(nodes[1].nodeID), nodesConfig[nodes[1].nodeID]); err != nil {
		log.Fatalf("Gagal menambahkan peer node2: %v", err)
	}
	if err := leaderNode.AddPeer(raft.ServerID(nodes[2].nodeID), nodesConfig[nodes[2].nodeID]); err != nil {
		log.Fatalf("Gagal menambahkan peer node3: %v", err)
	}

	log.Println("Menunggu cluster stabil...")
	time.Sleep(2 * time.Second)

	// Interaksi CLI
	fmt.Println("\n===================================")
	fmt.Println("Cluster RAFT siap.")
	fmt.Println("Contoh perintah:")
	fmt.Println("  set mykey myvalue")
	fmt.Println("  get mykey")
	fmt.Println("  exit")
	fmt.Println("===================================")

	scanner := bufio.NewScanner(os.Stdin)
	for {
		// PERBAIKAN: Cari tahu siapa leader saat ini sebelum setiap perintah
		var currentLeader *Node
		for _, n := range nodes {
			if n.raft.State() == raft.Leader {
				currentLeader = n
				break
			}
		}

		if currentLeader == nil {
			fmt.Println("Saat ini tidak ada leader, mohon tunggu...")
			time.Sleep(2 * time.Second)
			continue
		}

		fmt.Printf("(Leader: %s)> ", currentLeader.nodeID)
		if !scanner.Scan() {
			break
		}
		line := scanner.Text()
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}

		switch parts[0] {
		case "set":
			if len(parts) != 3 {
				fmt.Println("Error: set <key> <value>")
				continue
			}
			cmd := Command{Op: "set", Key: parts[1], Value: parts[2]}
			future, err := currentLeader.Apply(cmd) // Gunakan currentLeader
			if err != nil {
				fmt.Printf("Error mengirim perintah ke Raft: %v\n", err)
				continue
			}

			if err := future.Error(); err != nil {
				fmt.Printf("Error dari Raft apply: %v\n", err)
			} else {
				fmt.Println("OK")
			}

		case "get":
			if len(parts) != 2 {
				fmt.Println("Error: get <key>")
				continue
			}
			val, ok := currentLeader.fsm.Get(parts[1]) // Gunakan currentLeader
			if ok {
				fmt.Println(val)
			} else {
				fmt.Println("(nil)")
			}

		case "exit":
			return
		default:
			fmt.Println("Perintah tidak dikenal.")
		}
	}
}
