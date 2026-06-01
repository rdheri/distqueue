package config

import "testing"

func TestParsePeers(t *testing.T) {
	peers, err := parsePeers("coord1=coord1:9080, coord2=coord2:9080 ,coord3=coord3:9080")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(peers) != 3 {
		t.Fatalf("expected 3 peers, got %d", len(peers))
	}
	if peers[0].ID != "coord1" || peers[0].Address != "coord1:9080" {
		t.Fatalf("peer 0 parsed wrong: %+v", peers[0])
	}
	if peers[2].Address != "coord3:9080" {
		t.Fatalf("peer 2 parsed wrong: %+v", peers[2])
	}
}

func TestParsePeersEmpty(t *testing.T) {
	peers, err := parsePeers("   ")
	if err != nil {
		t.Fatalf("empty peers should not error: %v", err)
	}
	if peers != nil {
		t.Fatalf("expected nil peers, got %+v", peers)
	}
}

func TestParsePeersInvalid(t *testing.T) {
	if _, err := parsePeers("coord1:9080"); err == nil {
		t.Fatal("expected error for entry missing 'id=' prefix")
	}
}

func TestSplitCSVTrimsAndDropsTrailingSlash(t *testing.T) {
	got := splitCSV("http://a:8080/, http://b:8080 ,, http://c:8080/")
	want := []string{"http://a:8080", "http://b:8080", "http://c:8080"}
	if len(got) != len(want) {
		t.Fatalf("expected %d urls, got %d (%v)", len(want), len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("url %d: got %q want %q", i, got[i], want[i])
		}
	}
}
