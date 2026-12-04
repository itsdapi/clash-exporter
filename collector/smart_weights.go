package collector

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Smart group weights. Only forks of mihomo that implement `type: smart`
// (vernesong Alpha, or a stable+smart patch) expose GET /group/weights; a
// standard core answers 404 and the exporter reports weights_up=0.
//
// Response shape:
//
//	{"errors": {}, "weights": {"group name": [{"Name": "...", "Rank": "MostUsed", "Weight": 100}]}}
//
// A smart group with no traffic yet has a null entry and produces no series.

const (
	smartWeightsInterval = 60 * time.Second
	smartWeightsTimeout  = 10 * time.Second
)

type smartNodeRank struct {
	Name   string  `json:"Name"`
	Rank   string  `json:"Rank"`
	Weight float64 `json:"Weight"`
}

type smartWeightsMessage struct {
	Weights map[string][]smartNodeRank `json:"weights"`
	Errors  map[string]string          `json:"errors"`
}

type smartWeightsSnapshot struct {
	weights     map[string][]smartNodeRank
	up          bool
	lastSuccess time.Time
}

type smartWeightsMetrics struct {
	mu   sync.RWMutex
	snap smartWeightsSnapshot

	weightDesc *prometheus.Desc
	rankedDesc *prometheus.Desc
	upDesc     *prometheus.Desc
	tsDesc     *prometheus.Desc
}

var smartMetrics = &smartWeightsMetrics{
	snap: smartWeightsSnapshot{weights: map[string][]smartNodeRank{}},
	weightDesc: prometheus.NewDesc(
		"clash_smart_node_weight",
		"Weight of a node in a smart proxy group, normalized so the group's best node is 100.",
		[]string{"group", "node", "rank"}, nil,
	),
	rankedDesc: prometheus.NewDesc(
		"clash_smart_ranked_nodes",
		"Number of nodes in the smart proxy group with a non-zero learned weight.",
		[]string{"group"}, nil,
	),
	upDesc: prometheus.NewDesc(
		"clash_smart_weights_up",
		"1 if the last poll of /group/weights succeeded, 0 otherwise.",
		nil, nil,
	),
	tsDesc: prometheus.NewDesc(
		"clash_smart_weights_last_success_timestamp_seconds",
		"Unix time of the last successful poll of /group/weights.",
		nil, nil,
	),
}

func (m *smartWeightsMetrics) Describe(ch chan<- *prometheus.Desc) {
	ch <- m.weightDesc
	ch <- m.rankedDesc
	ch <- m.upDesc
	ch <- m.tsDesc
}

func (m *smartWeightsMetrics) Collect(ch chan<- prometheus.Metric) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	up := 0.0
	if m.snap.up {
		up = 1
	}
	ch <- prometheus.MustNewConstMetric(m.upDesc, prometheus.GaugeValue, up)
	ch <- prometheus.MustNewConstMetric(m.tsDesc, prometheus.GaugeValue, float64(m.snap.lastSuccess.Unix()))

	for group, nodes := range m.snap.weights {
		ranked := 0
		for _, n := range nodes {
			ch <- prometheus.MustNewConstMetric(m.weightDesc, prometheus.GaugeValue, n.Weight, group, n.Name, n.Rank)
			if n.Weight > 0 {
				ranked++
			}
		}
		ch <- prometheus.MustNewConstMetric(m.rankedDesc, prometheus.GaugeValue, float64(ranked), group)
	}
}

// SmartWeights polls the core's weight ranking and feeds smartMetrics.
type SmartWeights struct {
	client *http.Client
}

func (*SmartWeights) Name() string { return "smart_weights" }

func (s *SmartWeights) Collect(config CollectConfig) error {
	log.Println("starting collector:", s.Name())
	s.client = &http.Client{Timeout: smartWeightsTimeout}

	ticker := time.NewTicker(smartWeightsInterval)
	defer ticker.Stop()

	var lastErr string
	for {
		err := s.poll(config)
		switch {
		case err == nil:
			lastErr = ""
		case err.Error() != lastErr:
			lastErr = err.Error()
			log.Println("smart_weights:", lastErr)
		}
		<-ticker.C
	}
}

func (s *SmartWeights) poll(config CollectConfig) error {
	endpoint := fmt.Sprintf("http://%s/group/weights", config.ClashHost)
	req, err := http.NewRequest("GET", endpoint, nil)
	if err != nil {
		return err
	}
	if config.ClashToken != "" {
		req.Header.Set("Authorization", "Bearer "+config.ClashToken)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		smartMetrics.setDown()
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		smartMetrics.setDown()
		if resp.StatusCode == http.StatusNotFound {
			return fmt.Errorf("/group/weights not found: core has no smart groups")
		}
		return fmt.Errorf("/group/weights returned %s", resp.Status)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		smartMetrics.setDown()
		return err
	}

	var msg smartWeightsMessage
	if err := json.Unmarshal(body, &msg); err != nil {
		smartMetrics.setDown()
		return err
	}
	if msg.Weights == nil {
		smartMetrics.setDown()
		return fmt.Errorf("/group/weights returned no weights object")
	}

	weights := make(map[string][]smartNodeRank, len(msg.Weights))
	for group, nodes := range msg.Weights {
		if nodes == nil {
			continue
		}
		weights[group] = nodes
	}

	smartMetrics.mu.Lock()
	smartMetrics.snap = smartWeightsSnapshot{
		weights:     weights,
		up:          true,
		lastSuccess: time.Now(),
	}
	smartMetrics.mu.Unlock()

	return nil
}

func (m *smartWeightsMetrics) setDown() {
	m.mu.Lock()
	m.snap.up = false
	m.mu.Unlock()
}

func init() {
	prometheus.MustRegister(smartMetrics)
	Register(new(SmartWeights))
}
