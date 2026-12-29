package main

import "testing"

func TestKeyLabel(t *testing.T) {
	cases := map[string]string{
		"vr:AbCdEfGh12": "vr:Gh12",
		"ai:AIzaSyXyZw": "ai:XyZw",
		"AIzaSyAbCdEf":  "ai:CdEf",
		"AQ.ABCDEFGHIJ": "vr:GHIJ",
		"abc":           "vr:????",
		"":              "vr:????",
	}
	for in, want := range cases {
		if got := keyLabel(in); got != want {
			t.Errorf("keyLabel(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSplitFrontSecret(t *testing.T) {
	base, secret := splitFrontSecret("relay.example.workers.dev?key=shh")
	if base != "https://relay.example.workers.dev" || secret != "shh" {
		t.Errorf("splitFrontSecret with secret: base=%q secret=%q", base, secret)
	}
	base, secret = splitFrontSecret("http://127.0.0.1:18100/")
	if base != "http://127.0.0.1:18100" || secret != "" {
		t.Errorf("splitFrontSecret local: base=%q secret=%q", base, secret)
	}
}

func TestTorFrontURL(t *testing.T) {
	f := torFront{base: "https://r.example", key: "k1"}
	got := torFrontURL(f, "https://aiplatform.googleapis.com/v1/publishers/google/models/g:generateContent")
	want := "https://r.example/proxy?url=" + "https%3A%2F%2Faiplatform.googleapis.com%2Fv1%2Fpublishers%2Fgoogle%2Fmodels%2Fg%3AgenerateContent" + "&key=k1"
	if got != want {
		t.Errorf("torFrontURL:\n got %s\nwant %s", got, want)
	}
}

func TestTorFrontsActive(t *testing.T) {
	old := torFronts
	defer func() { torFronts = old }()
	torFronts = nil
	if torFrontsActive("vertex") {
		t.Error("no fronts configured — vertex must NOT route through tor fronts")
	}
	torFronts = []torFront{{base: "https://r", tag: "tor:r#1"}}
	if !torFrontsActive("vertex") {
		t.Error("fronts configured — vertex must route through tor fronts")
	}
	if torFrontsActive("ai-studio") {
		t.Error("ai-studio must ALWAYS dial direct (tor fronts are vertex-only)")
	}
}

func TestInitTorFrontsExpansion(t *testing.T) {
	old := torFronts
	defer func() { torFronts = old }()
	t.Setenv("TOR_PROXY_URL", "https://a.example, b.example?key=s, direct")
	t.Setenv("TOR_COPIES", "2")
	initTorFronts()
	if len(torFronts) != 4 {
		t.Fatalf("want 4 candidates (2 URLs x 2 copies, 'direct' skipped), got %d", len(torFronts))
	}
	if torFronts[0].tag != "tor:a.example#1" || torFronts[1].tag != "tor:a.example#2" {
		t.Errorf("front A expansion wrong: %q %q", torFronts[0].tag, torFronts[1].tag)
	}
	if torFronts[2].base != "https://b.example" || torFronts[2].key != "s" {
		t.Errorf("front B base/secret wrong: %q %q", torFronts[2].base, torFronts[2].key)
	}
}
