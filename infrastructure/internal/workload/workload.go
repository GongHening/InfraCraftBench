// Package workload loads named workload definitions (task/workload/WL-*.yaml)
// and generates keys, values and operation choices from a seed.
package workload

import (
	"fmt"
	"math"
	"math/rand/v2"
	"os"

	"gopkg.in/yaml.v3"
)

type Def struct {
	Name                     string             `yaml:"name"`
	Loop                     string             `yaml:"loop"`
	Arrival                  string             `yaml:"arrival"`
	Connections              int                `yaml:"connections"`
	MaxInFlightPerConnection int                `yaml:"max_in_flight_per_connection"`
	Keyspace                 Keyspace           `yaml:"keyspace"`
	Distribution             Distribution       `yaml:"distribution"`
	Values                   Values             `yaml:"values"`
	Mix                      map[string]float64 `yaml:"mix"`
	ScanLimit                uint32             `yaml:"scan_limit"`
	LoadPhase                struct {
		Enabled bool `yaml:"enabled"`
	} `yaml:"load_phase"`
	WarmupS float64 `yaml:"warmup_s"`
	WindowS float64 `yaml:"window_s"`
}

type Keyspace struct {
	Count     int    `yaml:"count"`
	KeyBytes  int    `yaml:"key_bytes"`
	KeyFormat string `yaml:"key_format"`
}

type Distribution struct {
	Kind      string  `yaml:"kind"`
	ZipfTheta float64 `yaml:"zipf_theta"`
	Scramble  bool    `yaml:"scramble"`
}

type Values struct {
	Bytes   int    `yaml:"bytes"`
	Content string `yaml:"content"`
}

func Load(path string) (*Def, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var d Def
	if err := yaml.Unmarshal(raw, &d); err != nil {
		return nil, err
	}
	if d.Connections <= 0 || d.Keyspace.Count <= 0 {
		return nil, fmt.Errorf("%s: connections and keyspace.count must be positive", path)
	}
	if d.MaxInFlightPerConnection <= 0 {
		d.MaxInFlightPerConnection = 128
	}
	return &d, nil
}

// Key formats key index i.
func (d *Def) Key(i int) []byte {
	k := []byte(fmt.Sprintf(d.Keyspace.KeyFormat, i))
	if d.Keyspace.KeyBytes > 0 && len(k) != d.Keyspace.KeyBytes {
		panic(fmt.Sprintf("key_format yields %d bytes, want %d", len(k), d.Keyspace.KeyBytes))
	}
	return k
}

// KeyChooser picks key indexes.
type KeyChooser interface{ Next(r *rand.Rand) int }

func (d *Def) Chooser() KeyChooser {
	switch d.Distribution.Kind {
	case "zipfian":
		return NewZipfian(d.Keyspace.Count, d.Distribution.ZipfTheta, d.Distribution.Scramble)
	default:
		return uniform(d.Keyspace.Count)
	}
}

type uniform int

func (u uniform) Next(r *rand.Rand) int { return r.IntN(int(u)) }

// Zipfian is YCSB's ZipfianGenerator (Gray et al., "Quickly generating
// billion-record synthetic databases"), optionally scrambled with FNV-1a so
// that popular items are spread over the key space.
type Zipfian struct {
	n                         int
	theta, alpha, zetan, eta  float64
	zeta2                     float64
	scramble                  bool
}

func NewZipfian(n int, theta float64, scramble bool) *Zipfian {
	z := &Zipfian{n: n, theta: theta, scramble: scramble}
	z.zeta2 = zeta(2, theta)
	z.zetan = zeta(n, theta)
	z.alpha = 1 / (1 - theta)
	z.eta = (1 - math.Pow(2/float64(n), 1-theta)) / (1 - z.zeta2/z.zetan)
	return z
}

func zeta(n int, theta float64) float64 {
	s := 0.0
	for i := 1; i <= n; i++ {
		s += 1 / math.Pow(float64(i), theta)
	}
	return s
}

func (z *Zipfian) Next(r *rand.Rand) int {
	u := r.Float64()
	uz := u * z.zetan
	var v int
	switch {
	case uz < 1:
		v = 0
	case uz < 1+math.Pow(0.5, z.theta):
		v = 1
	default:
		v = int(float64(z.n) * math.Pow(z.eta*u-z.eta+1, z.alpha))
	}
	if v >= z.n {
		v = z.n - 1
	}
	if z.scramble {
		v = int(fnv64(uint64(v)) % uint64(z.n))
	}
	return v
}

func fnv64(v uint64) uint64 {
	h := uint64(0xcbf29ce484222325)
	for i := 0; i < 8; i++ {
		h ^= v & 0xff
		h *= 0x100000001b3
		v >>= 8
	}
	return h
}

// Mix picks operation names according to the probabilities.
type Mix struct {
	names []string
	cum   []float64
}

func (d *Def) NewMix() *Mix {
	m := &Mix{}
	order := []string{"GET", "PUT", "DELETE", "SCAN", "CAS"}
	total := 0.0
	for _, n := range order {
		if p, ok := d.Mix[n]; ok && p > 0 {
			total += p
			m.names = append(m.names, n)
			m.cum = append(m.cum, total)
		}
	}
	for i := range m.cum {
		m.cum[i] /= total
	}
	return m
}

func (m *Mix) Next(r *rand.Rand) string {
	u := r.Float64()
	for i, c := range m.cum {
		if u < c {
			return m.names[i]
		}
	}
	return m.names[len(m.names)-1]
}

func (m *Mix) Names() []string { return m.names }
