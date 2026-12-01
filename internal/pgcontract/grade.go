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
