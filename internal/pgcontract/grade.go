package pgcontract

// Workload is how much work an operation does on the production relation, the first axis of the level grading.
type Workload uint8

const (
	// WorkloadNone is a catalog-only or concurrent operation, whatever the relation size.
	WorkloadNone Workload = 0
	// WorkloadSmall is below the small rows or size threshold.
	WorkloadSmall Workload = 1
	// WorkloadLarge is below the large rows or size threshold.
	WorkloadLarge Workload = 2
	// WorkloadHuge is anything above the large threshold.
	WorkloadHuge Workload = 3
)

var workloadNames = map[Workload]string{
	WorkloadNone:  "NONE",
	WorkloadSmall: "SMALL",
	WorkloadLarge: "LARGE",
	WorkloadHuge:  "HUGE",
}

var workloadAliases = buildAliases(workloadNames, nil)

func (w Workload) String() string {
	if name, ok := workloadNames[w]; ok {
		return name
	}
	return "UNKNOWN"
}

// ParseWorkload resolves any spelling of a workload.
func ParseWorkload(s string) (Workload, error) {
	return parseEnum(s, workloadAliases)
}

func (w Workload) MarshalText() ([]byte, error) {
	return marshalEnum(w, workloadNames)
}

func (w *Workload) UnmarshalText(data []byte) error {
	parsed, err := ParseWorkload(string(data))
	if err != nil {
		return err
	}
	*w = parsed
	return nil
}

func (w Workload) MarshalYAML() (any, error) {
	return w.String(), nil
}

func (w *Workload) UnmarshalYAML(unmarshal func(any) error) error {
	var s string
	if err := unmarshal(&s); err != nil {
		return err
	}
	return w.UnmarshalText([]byte(s))
}

// Traffic is how busy the affected production relation is, the second axis of the level grading.
type Traffic uint8

const (
	TrafficCold Traffic = 0
	TrafficWarm Traffic = 1
	TrafficHot  Traffic = 2
)

var trafficNames = map[Traffic]string{
	TrafficCold: "COLD",
	TrafficWarm: "WARM",
	TrafficHot:  "HOT",
}

var trafficAliases = buildAliases(trafficNames, nil)

func (t Traffic) String() string {
	if name, ok := trafficNames[t]; ok {
		return name
	}
	return "UNKNOWN"
}

// ParseTraffic resolves any spelling of a traffic.
func ParseTraffic(s string) (Traffic, error) {
	return parseEnum(s, trafficAliases)
}

func (t Traffic) MarshalText() ([]byte, error) {
	return marshalEnum(t, trafficNames)
}

func (t *Traffic) UnmarshalText(data []byte) error {
	parsed, err := ParseTraffic(string(data))
	if err != nil {
		return err
	}
	*t = parsed
	return nil
}

func (t Traffic) MarshalYAML() (any, error) {
	return t.String(), nil
}

func (t *Traffic) UnmarshalYAML(unmarshal func(any) error) error {
	var s string
	if err := unmarshal(&s); err != nil {
		return err
	}
	return t.UnmarshalText([]byte(s))
}

// MaxTraffic returns the busiest of the given traffics, TrafficCold for none.
func MaxTraffic(traffics ...Traffic) Traffic {
	busiest := TrafficCold
	for _, t := range traffics {
		if t > busiest {
			busiest = t
		}
	}
	return busiest
}

// gradeMatrix is the level of a finding by workload and traffic. LevelUnset cells are information, not warnings.
var gradeMatrix = [4][3]Level{
	WorkloadNone:  {TrafficCold: LevelUnset, TrafficWarm: LevelUnset, TrafficHot: LevelUnset},
	WorkloadSmall: {TrafficCold: LevelUnset, TrafficWarm: LevelLow, TrafficHot: LevelMedium},
	WorkloadLarge: {TrafficCold: LevelLow, TrafficWarm: LevelMedium, TrafficHot: LevelHigh},
	WorkloadHuge:  {TrafficCold: LevelMedium, TrafficWarm: LevelHigh, TrafficHot: LevelHigh},
}

// GradeLevel is the level of a finding from its workload and traffic. LevelUnset means the finding is information.
func GradeLevel(workload Workload, traffic Traffic) Level {
	return gradeMatrix[workload][traffic]
}

// GradingSource is where the data points a finding level was graded on came from.
//
// Ordinals carry meaning: max() over the data points of a finding gives Pin when any was pinned, Default when any fell
// back to the defaults, and Prod otherwise.
type GradingSource uint8

const (
	// GradingSourceUnset is a finding the grading left alone: ungraded, or its level decided by the rule.
	GradingSourceUnset GradingSource = 0
	// GradingSourceProd is graded on production statistics, or on data points that need none.
	GradingSourceProd GradingSource = 1
	// GradingSourceDefault is graded on at least one default, production lacking the data point.
	GradingSourceDefault GradingSource = 2
	// GradingSourcePin is graded on at least one data point pinned by the user.
	GradingSourcePin GradingSource = 3
)

var gradingSourceNames = map[GradingSource]string{
	GradingSourceUnset:   "UNSET",
	GradingSourceProd:    "PROD",
	GradingSourceDefault: "DEFAULT",
	GradingSourcePin:     "PIN",
}

var gradingSourceAliases = buildAliases(gradingSourceNames, map[string]GradingSource{
	"": GradingSourceUnset,
})

func (s GradingSource) String() string {
	if name, ok := gradingSourceNames[s]; ok {
		return name
	}
	return "UNKNOWN"
}

// ParseGradingSource resolves any spelling of a grading source. Empty is GradingSourceUnset.
func ParseGradingSource(s string) (GradingSource, error) {
	return parseEnum(s, gradingSourceAliases)
}

func (s GradingSource) MarshalText() ([]byte, error) {
	return marshalEnum(s, gradingSourceNames)
}

func (s *GradingSource) UnmarshalText(data []byte) error {
	parsed, err := ParseGradingSource(string(data))
	if err != nil {
		return err
	}
	*s = parsed
	return nil
}

func (s GradingSource) MarshalYAML() (any, error) {
	return s.String(), nil
}

func (s *GradingSource) UnmarshalYAML(unmarshal func(any) error) error {
	var str string
	if err := unmarshal(&str); err != nil {
		return err
	}
	return s.UnmarshalText([]byte(str))
}
