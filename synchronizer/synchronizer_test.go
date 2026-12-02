package synchronizer

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/splitio/go-split-commons/v10/conf"
	"github.com/splitio/go-split-commons/v10/dtos"
	"github.com/splitio/go-split-commons/v10/engine/grammar"
	"github.com/splitio/go-split-commons/v10/engine/grammar/constants"
	"github.com/splitio/go-split-commons/v10/flagsets"
	hcMock "github.com/splitio/go-split-commons/v10/healthcheck/mocks"
	"github.com/splitio/go-split-commons/v10/push"
	"github.com/splitio/go-split-commons/v10/service"
	"github.com/splitio/go-split-commons/v10/service/api"
	"github.com/splitio/go-split-commons/v10/service/api/specs"
	httpMocks "github.com/splitio/go-split-commons/v10/service/mocks"
	"github.com/splitio/go-split-commons/v10/storage/inmemory/mutexmap"
	"github.com/splitio/go-split-commons/v10/storage/mocks"
	storageMock "github.com/splitio/go-split-commons/v10/storage/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	syncMocks "github.com/splitio/go-split-commons/v10/synchronizer/mocks"
	"github.com/splitio/go-split-commons/v10/synchronizer/worker/event"
	"github.com/splitio/go-split-commons/v10/synchronizer/worker/impression"
	"github.com/splitio/go-split-commons/v10/synchronizer/worker/segment"
	"github.com/splitio/go-split-commons/v10/synchronizer/worker/split"
	"github.com/splitio/go-split-commons/v10/tasks"
	"github.com/splitio/go-split-commons/v10/telemetry"

	"github.com/splitio/go-toolkit/v5/common"
	"github.com/splitio/go-toolkit/v5/datastructures/set"
	"github.com/splitio/go-toolkit/v5/logging"
)

func validReqParams(t *testing.T, fetchOptions service.RequestParams) {
	req, _ := http.NewRequest("GET", "test", nil)
	fetchOptions.Apply(req)
	if req.Header.Get("Cache-Control") != "no-cache" {
		t.Error("Wrong header")
	}
	if req.URL.Query().Get("since") != "-1" {
		t.Error("Wrong since")
	}
}

func TestSyncAllErrorSplits(t *testing.T) {
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitFetcher := &httpMocks.MockSplitFetcher{}
	splitFetcher.On("Fetch", mock.Anything).Return(nil, errors.New("some"))
	splitAPI := api.SplitAPI{SplitFetcher: splitFetcher}
	splitMockStorage := &storageMock.SplitStorageMock{}
	splitMockStorage.On("ChangeNumber").Return(int64(-1), nil).Times(2)
	telemetryMockStorage := storageMock.MockTelemetryStorage{
		RecordSuccessfulSyncCall: func(resource int, time time.Time) {},
	}
	appMonitorMock := &hcMock.ApplicationMonitorMock{}
	appMonitorMock.On("NotifyEvent", mock.Anything).Return().Once()
	advanced := conf.AdvancedConfig{EventsQueueSize: 100, EventsBulkSize: 100, HTTPTimeout: 100, ImpressionsBulkSize: 100, ImpressionsQueueSize: 100, SegmentQueueSize: 50, SegmentWorkers: 5}
	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	ruleBasedSegmentMockStorage.On("ChangeNumber").Return(int64(-1)).Times(2)

	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}

	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	splitUpdater := split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, appMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder, false, specs.FLAG_V1_3)

	workers := Workers{
		SplitUpdater:       splitUpdater,
		SegmentUpdater:     segment.NewSegmentUpdater(splitMockStorage, storageMock.MockSegmentStorage{}, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, appMonitorMock),
		EventRecorder:      event.NewEventRecorderSingle(storageMock.MockEventStorage{}, splitAPI.EventRecorder, logger, dtos.Metadata{}, telemetryMockStorage),
		ImpressionRecorder: impression.NewRecorderSingle(storageMock.MockImpressionStorage{}, splitAPI.ImpressionRecorder, logger, dtos.Metadata{}, conf.ImpressionsModeDebug, telemetryMockStorage),
		TelemetryRecorder:  telemetry.NewTelemetrySynchronizer(telemetryMockStorage, nil, nil, nil, nil, dtos.Metadata{}, telemetryMockStorage),
	}
	splitTasks := SplitTasks{
		EventSyncTask:      tasks.NewRecordEventsTask(workers.EventRecorder, advanced.EventsBulkSize, 10, logger),
		ImpressionSyncTask: tasks.NewRecordImpressionsTask(workers.ImpressionRecorder, 10, logger, advanced.ImpressionsBulkSize),
		SegmentSyncTask:    tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 10, advanced.SegmentWorkers, advanced.SegmentQueueSize, logger, appMonitorMock),
		SplitSyncTask:      tasks.NewFetchSplitsTask(workers.SplitUpdater, 10, logger),
		TelemetrySyncTask:  tasks.NewRecordTelemetryTask(workers.TelemetryRecorder, 10, logger),
	}
	syncForTest := NewSynchronizer(advanced, splitTasks, workers, logger, nil)
	err := syncForTest.SyncAll()
	assert.NotNil(t, err)

	splitFetcher.AssertExpectations(t)
	splitMockStorage.AssertExpectations(t)
	appMonitorMock.AssertExpectations(t)
	ruleBasedSegmentMockStorage.AssertExpectations(t)
}

func TestSyncAllErrorInSegments(t *testing.T) {
	var segmentFetchCalled int64
	mockedSplit1 := dtos.SplitDTO{Name: "split1", Killed: false, Status: "ACTIVE", TrafficTypeName: "one"}
	mockedSplit2 := dtos.SplitDTO{Name: "split2", Killed: true, Status: "ACTIVE", TrafficTypeName: "two"}
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitFetcher := &httpMocks.MockSplitFetcher{}
	response := &dtos.FFResponseV13{
		SplitChanges: dtos.RuleChangesDTO{
			FeatureFlags: dtos.FeatureFlagsDTO{
				Splits: []dtos.SplitDTO{mockedSplit1, mockedSplit2},
				Since:  3,
				Till:   3,
			},
		},
	}

	splitFetcher.On("Fetch", mock.Anything).Return(response, nil)
	splitAPI := api.SplitAPI{
		SplitFetcher: splitFetcher,
		SegmentFetcher: httpMocks.MockSegmentFetcher{
			FetchCall: func(name string, fetchOptions *service.SegmentRequestParams) (*dtos.SegmentChangesDTO, error) {
				atomic.AddInt64(&segmentFetchCalled, 1)
				validReqParams(t, fetchOptions)
				if name != "segment1" && name != "segment2" {
					t.Error("Wrong name")
				}
				return nil, errors.New("some")
			},
		},
	}
	splitMockStorage := &storageMock.SplitStorageMock{}
	splitMockStorage.On("ChangeNumber").Return(int64(-1), nil).Times(2)
	splitMockStorage.On("Update", mock.Anything, []dtos.SplitDTO{}, int64(3)).Return().Once()
	splitMockStorage.On("SegmentNames").Return(set.NewSet("segment1", "segment2")).Once()
	segmentMockStorage := storageMock.MockSegmentStorage{
		ChangeNumberCall: func(segmentName string) (int64, error) { return -1, nil },
	}
	telemetryMockStorage := storageMock.MockTelemetryStorage{
		RecordSuccessfulSyncCall: func(resource int, time time.Time) {},
		RecordSyncLatencyCall:    func(resource int, latency time.Duration) {},
	}
	appMonitorMock := &hcMock.ApplicationMonitorMock{}
	appMonitorMock.On("NotifyEvent", mock.Anything).Return().Times(4)
	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	ruleBasedSegmentMockStorage.On("Segments").Return(set.NewSet())
	ruleBasedSegmentMockStorage.On("ChangeNumber").Maybe().Return(int64(-1))
	ruleBasedSegmentMockStorage.On("Update", mock.Anything, mock.Anything, mock.Anything).Maybe().Return(nil)
	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}
	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	splitUpdater := split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, appMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder, false, specs.FLAG_V1_3)
	advanced := conf.AdvancedConfig{EventsQueueSize: 100, EventsBulkSize: 100, HTTPTimeout: 100, ImpressionsBulkSize: 100, ImpressionsQueueSize: 100, SegmentQueueSize: 50, SegmentWorkers: 5}
	workers := Workers{
		SplitUpdater:       splitUpdater,
		SegmentUpdater:     segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, appMonitorMock),
		EventRecorder:      event.NewEventRecorderSingle(storageMock.MockEventStorage{}, splitAPI.EventRecorder, logger, dtos.Metadata{}, telemetryMockStorage),
		ImpressionRecorder: impression.NewRecorderSingle(storageMock.MockImpressionStorage{}, splitAPI.ImpressionRecorder, logger, dtos.Metadata{}, conf.ImpressionsModeDebug, telemetryMockStorage),
		TelemetryRecorder:  telemetry.NewTelemetrySynchronizer(telemetryMockStorage, nil, nil, nil, nil, dtos.Metadata{}, telemetryMockStorage),
	}
	splitTasks := SplitTasks{
		EventSyncTask:      tasks.NewRecordEventsTask(workers.EventRecorder, advanced.EventsBulkSize, 10, logger),
		ImpressionSyncTask: tasks.NewRecordImpressionsTask(workers.ImpressionRecorder, 10, logger, advanced.ImpressionsBulkSize),
		SegmentSyncTask:    tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 10, advanced.SegmentWorkers, advanced.SegmentQueueSize, logger, appMonitorMock),
		SplitSyncTask:      tasks.NewFetchSplitsTask(workers.SplitUpdater, 10, logger),
		TelemetrySyncTask:  tasks.NewRecordTelemetryTask(workers.TelemetryRecorder, 10, logger),
	}
	syncForTest := NewSynchronizer(advanced, splitTasks, workers, logger, nil)
	err := syncForTest.SyncAll()
	assert.NotNil(t, err)
	assert.Equal(t, int64(2), atomic.LoadInt64(&segmentFetchCalled))

	splitFetcher.AssertExpectations(t)
	splitMockStorage.AssertExpectations(t)
	appMonitorMock.AssertExpectations(t)
	ruleBasedSegmentMockStorage.AssertExpectations(t)
}

func TestSyncAllOk(t *testing.T) {
	var segmentFetchCalled int64
	mockedSplit1 := dtos.SplitDTO{Name: "split1", Killed: false, Status: "ACTIVE", TrafficTypeName: "one"}
	mockedSplit2 := dtos.SplitDTO{Name: "split2", Killed: true, Status: "ACTIVE", TrafficTypeName: "two"}
	logger := logging.NewLogger(&logging.LoggerOptions{})
	response := &dtos.FFResponseV13{
		SplitChanges: dtos.RuleChangesDTO{
			FeatureFlags: dtos.FeatureFlagsDTO{
				Splits: []dtos.SplitDTO{mockedSplit1, mockedSplit2},
				Since:  3,
				Till:   3,
			},
		},
	}
	splitFetcher := &httpMocks.MockSplitFetcher{}
	splitFetcher.On("Fetch", mock.Anything).Return(response, nil)
	splitAPI := api.SplitAPI{
		SplitFetcher: splitFetcher,
		SegmentFetcher: httpMocks.MockSegmentFetcher{
			FetchCall: func(name string, fetchOptions *service.SegmentRequestParams) (*dtos.SegmentChangesDTO, error) {
				atomic.AddInt64(&segmentFetchCalled, 1)
				if name != "segment1" && name != "segment2" {
					t.Error("Wrong name")
				}
				validReqParams(t, fetchOptions)
				return &dtos.SegmentChangesDTO{
					Name:    name,
					Added:   []string{"some"},
					Removed: []string{},
					Since:   123,
					Till:    123,
				}, nil
			},
		},
	}
	splitMockStorage := &storageMock.SplitStorageMock{}
	splitMockStorage.On("ChangeNumber").Return(int64(-1), nil).Times(2)
	splitMockStorage.On("Update", mock.Anything, []dtos.SplitDTO{}, int64(3)).Return().Once()
	splitMockStorage.On("SegmentNames").Return(set.NewSet("segment1", "segment2")).Once()
	segmentMockStorage := storageMock.MockSegmentStorage{
		ChangeNumberCall: func(segmentName string) (int64, error) { return -1, nil },
		KeysCall: func(segmentName string) *set.ThreadUnsafeSet {
			if segmentName != "segment1" && segmentName != "segment2" {
				t.Error("Wrong name")
			}
			return nil
		},
		UpdateCall: func(name string, toAdd *set.ThreadUnsafeSet, toRemove *set.ThreadUnsafeSet, changeNumber int64) error {
			if name != "segment1" && name != "segment2" {
				t.Error("Wrong name")
			}
			return nil
		},
	}
	telemetryMockStorage := storageMock.MockTelemetryStorage{
		RecordSuccessfulSyncCall: func(resource int, time time.Time) {},
		RecordSyncLatencyCall:    func(resource int, latency time.Duration) {},
	}
	appMonitorMock := &hcMock.ApplicationMonitorMock{}
	appMonitorMock.On("NotifyEvent", mock.Anything).Return().Times(4)
	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	ruleBasedSegmentMockStorage.On("Segments").Return(set.NewSet())
	ruleBasedSegmentMockStorage.On("ChangeNumber").Maybe().Return(int64(-1))
	ruleBasedSegmentMockStorage.On("Update", mock.Anything, mock.Anything, mock.Anything).Maybe().Return(nil)
	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}
	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	splitUpdater := split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, appMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder, false, specs.FLAG_V1_3)
	advanced := conf.AdvancedConfig{EventsQueueSize: 100, EventsBulkSize: 100, HTTPTimeout: 100, ImpressionsBulkSize: 100, ImpressionsQueueSize: 100, SegmentQueueSize: 50, SegmentWorkers: 5}
	workers := Workers{
		SplitUpdater:       splitUpdater,
		SegmentUpdater:     segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, appMonitorMock),
		EventRecorder:      event.NewEventRecorderSingle(storageMock.MockEventStorage{}, splitAPI.EventRecorder, logger, dtos.Metadata{}, telemetryMockStorage),
		ImpressionRecorder: impression.NewRecorderSingle(storageMock.MockImpressionStorage{}, splitAPI.ImpressionRecorder, logger, dtos.Metadata{}, conf.ImpressionsModeDebug, telemetryMockStorage),
		TelemetryRecorder:  telemetry.NewTelemetrySynchronizer(telemetryMockStorage, nil, nil, nil, nil, dtos.Metadata{}, telemetryMockStorage),
	}
	splitTasks := SplitTasks{
		EventSyncTask:      tasks.NewRecordEventsTask(workers.EventRecorder, advanced.EventsBulkSize, 10, logger),
		ImpressionSyncTask: tasks.NewRecordImpressionsTask(workers.ImpressionRecorder, 10, logger, advanced.ImpressionsBulkSize),
		SegmentSyncTask:    tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 10, advanced.SegmentWorkers, advanced.SegmentQueueSize, logger, appMonitorMock),
		SplitSyncTask:      tasks.NewFetchSplitsTask(workers.SplitUpdater, 10, logger),
		TelemetrySyncTask:  tasks.NewRecordTelemetryTask(workers.TelemetryRecorder, 10, logger),
	}
	syncForTest := NewSynchronizer(advanced, splitTasks, workers, logger, nil)
	err := syncForTest.SyncAll()
	assert.Nil(t, err)
	assert.Equal(t, int64(2), atomic.LoadInt64(&segmentFetchCalled))
	splitFetcher.AssertExpectations(t)
	splitMockStorage.AssertExpectations(t)
	appMonitorMock.AssertExpectations(t)
	ruleBasedSegmentMockStorage.AssertExpectations(t)
}

func TestPeriodicFetching(t *testing.T) {
	var segmentFetchCalled int64
	mockedSplit1 := dtos.SplitDTO{Name: "split1", Killed: false, Status: "ACTIVE", TrafficTypeName: "one"}
	mockedSplit2 := dtos.SplitDTO{Name: "split2", Killed: true, Status: "ACTIVE", TrafficTypeName: "two"}
	logger := logging.NewLogger(&logging.LoggerOptions{})

	response := &dtos.FFResponseV13{
		SplitChanges: dtos.RuleChangesDTO{
			FeatureFlags: dtos.FeatureFlagsDTO{
				Splits: []dtos.SplitDTO{mockedSplit1, mockedSplit2},
				Since:  3,
				Till:   3,
			},
		},
	}
	splitFetcher := &httpMocks.MockSplitFetcher{}
	splitFetcher.On("Fetch", mock.Anything).Return(response, nil).Once()
	splitAPI := api.SplitAPI{
		SplitFetcher: splitFetcher,
		SegmentFetcher: httpMocks.MockSegmentFetcher{
			FetchCall: func(name string, fetchOptions *service.SegmentRequestParams) (*dtos.SegmentChangesDTO, error) {
				atomic.AddInt64(&segmentFetchCalled, 1)
				if name != "segment1" && name != "segment2" {
					t.Error("Wrong name")
				}
				validReqParams(t, fetchOptions)
				return &dtos.SegmentChangesDTO{
					Name:    name,
					Added:   []string{"some"},
					Removed: []string{},
					Since:   123,
					Till:    123,
				}, nil
			},
		},
	}
	splitMockStorage := &storageMock.SplitStorageMock{}
	splitMockStorage.On("ChangeNumber").Return(int64(-1), nil)
	splitMockStorage.On("Update", mock.Anything, []dtos.SplitDTO{}, int64(3)).Return().Once()
	splitMockStorage.On("SegmentNames").Return(set.NewSet("segment1", "segment2")).Twice()
	segmentMockStorage := storageMock.MockSegmentStorage{
		ChangeNumberCall: func(segmentName string) (int64, error) { return -1, nil },
		KeysCall: func(segmentName string) *set.ThreadUnsafeSet {
			if segmentName != "segment1" && segmentName != "segment2" {
				t.Error("Wrong name")
			}
			return nil
		},
		UpdateCall: func(name string, toAdd *set.ThreadUnsafeSet, toRemove *set.ThreadUnsafeSet, changeNumber int64) error {
			if name != "segment1" && name != "segment2" {
				t.Error("Wrong name")
			}
			return nil
		},
	}
	telemetryMockStorage := storageMock.MockTelemetryStorage{
		RecordSuccessfulSyncCall: func(resource int, time time.Time) {},
		RecordSyncLatencyCall:    func(resource int, latency time.Duration) {},
	}
	appMonitorMock := &hcMock.ApplicationMonitorMock{}
	appMonitorMock.On("NotifyEvent", mock.Anything).Return()
	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	ruleBasedSegmentMockStorage.On("ChangeNumber").Return(int64(-1))
	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}
	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	splitUpdater := split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, appMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder, false, specs.FLAG_V1_3)
	advanced := conf.AdvancedConfig{EventsQueueSize: 100, EventsBulkSize: 100, HTTPTimeout: 100, ImpressionsBulkSize: 100, ImpressionsQueueSize: 100, SegmentQueueSize: 50, SegmentWorkers: 5}
	workers := Workers{
		SplitUpdater:   splitUpdater,
		SegmentUpdater: segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, appMonitorMock),
	}
	splitTasks := SplitTasks{
		SegmentSyncTask: tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 1, advanced.SegmentWorkers, advanced.SegmentQueueSize, logger, appMonitorMock),
		SplitSyncTask:   tasks.NewFetchSplitsTask(workers.SplitUpdater, 1, logger),
	}
	syncForTest := NewSynchronizer(advanced, splitTasks, workers, logger, nil)
	syncForTest.StartPeriodicFetching()
	time.Sleep(time.Millisecond * 2200)
	assert.Equal(t, int64(4), atomic.LoadInt64(&segmentFetchCalled))
	splitFetcher.AssertExpectations(t)
	splitMockStorage.AssertExpectations(t)
	appMonitorMock.AssertExpectations(t)
	ruleBasedSegmentMockStorage.AssertExpectations(t)
	syncForTest.StopPeriodicFetching()
}

func TestPeriodicRecording(t *testing.T) {
	var impressionsCalled int64
	var eventsCalled int64
	var statsCalled int64
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitAPI := api.SplitAPI{
		EventRecorder: httpMocks.MockEventRecorder{
			RecordCall: func(events []dtos.EventDTO, metadata dtos.Metadata) error {
				atomic.AddInt64(&eventsCalled, 1)
				assert.Len(t, events, 1)
				return nil
			},
		},
		ImpressionRecorder: httpMocks.MockImpressionRecorder{
			RecordCall: func(impressions []dtos.ImpressionsDTO, metadata dtos.Metadata, extraHeaders map[string]string) error {
				atomic.AddInt64(&impressionsCalled, 1)
				assert.Len(t, impressions, 1)
				return nil
			},
		},
		TelemetryRecorder: httpMocks.MockTelemetryRecorder{
			RecordStatsCall: func(stats dtos.Stats, metadata dtos.Metadata) error {
				atomic.AddInt64(&statsCalled, 1)
				return nil
			},
		},
	}
	impressionMockStorage := storageMock.MockImpressionStorage{
		PopNCall: func(n int64) ([]dtos.Impression, error) {
			assert.Equal(t, int64(100), n)
			return []dtos.Impression{{
				BucketingKey:   "someBucketingKey",
				ChangeNumber:   123456789,
				DefinitionName: "someFeature",
				KeyName:        "someKey",
				Label:          "someLabel",
				Time:           123456789,
				Treatment:      "someTreatment",
			}}, nil
		},
		EmptyCall: func() bool { return atomic.LoadInt64(&impressionsCalled) != 1 },
	}
	eventMockStorage := storageMock.MockEventStorage{
		PopNCall: func(n int64) ([]dtos.EventDTO, error) {
			assert.Equal(t, int64(100), n)
			return []dtos.EventDTO{{
				EventTypeID:     "someEvent",
				Key:             "someKey",
				Properties:      nil,
				Timestamp:       123456789,
				TrafficTypeName: "someTrafficType",
				Value:           nil,
			}}, nil
		},
		EmptyCall: func() bool { return atomic.LoadInt64(&eventsCalled) != 1 },
	}
	telemetryMockStorage := storageMock.MockTelemetryStorage{
		PopLatenciesCall:           func() dtos.MethodLatencies { return dtos.MethodLatencies{} },
		PopExceptionsCall:          func() dtos.MethodExceptions { return dtos.MethodExceptions{} },
		GetLastSynchronizationCall: func() dtos.LastSynchronization { return dtos.LastSynchronization{} },
		PopHTTPErrorsCall:          func() dtos.HTTPErrors { return dtos.HTTPErrors{} },
		PopHTTPLatenciesCall:       func() dtos.HTTPLatencies { return dtos.HTTPLatencies{} },
		GetImpressionsStatsCall:    func(dataType int) int64 { return 0 },
		GetEventsStatsCall:         func(dataType int) int64 { return 0 },
		PopTokenRefreshesCall:      func() int64 { return 0 },
		PopAuthRejectionsCall:      func() int64 { return 0 },
		PopStreamingEventsCall:     func() []dtos.StreamingEvent { return []dtos.StreamingEvent{} },
		GetSessionLengthCall:       func() int64 { return 0 },
		PopTagsCall:                func() []string { return []string{} },
		RecordSuccessfulSyncCall:   func(resource int, time time.Time) {},
		RecordSyncLatencyCall:      func(resource int, latency time.Duration) {},
		PopUpdatesFromSSECall:      func() dtos.UpdatesFromSSE { return dtos.UpdatesFromSSE{} },
	}
	splitMockStorage := &storageMock.SplitStorageMock{}
	splitMockStorage.On("SplitNames").Return([]string{})
	splitMockStorage.On("SegmentNames").Return(set.NewSet())
	segmentMockStorage := storageMock.MockSegmentStorage{
		SegmentKeysCountCall: func() int64 { return 30 },
	}
	appMonitorMock := &hcMock.ApplicationMonitorMock{}
	advanced := conf.AdvancedConfig{EventsQueueSize: 100, EventsBulkSize: 100, HTTPTimeout: 100, ImpressionsBulkSize: 100, ImpressionsQueueSize: 100, SegmentQueueSize: 50, SegmentWorkers: 5}
	workers := Workers{
		EventRecorder:      event.NewEventRecorderSingle(eventMockStorage, splitAPI.EventRecorder, logger, dtos.Metadata{}, telemetryMockStorage),
		ImpressionRecorder: impression.NewRecorderSingle(impressionMockStorage, splitAPI.ImpressionRecorder, logger, dtos.Metadata{}, conf.ImpressionsModeDebug, telemetryMockStorage),
		TelemetryRecorder:  telemetry.NewTelemetrySynchronizer(telemetryMockStorage, splitAPI.TelemetryRecorder, splitMockStorage, segmentMockStorage, logger, dtos.Metadata{}, telemetryMockStorage),
	}
	splitTasks := SplitTasks{
		EventSyncTask:      tasks.NewRecordEventsTask(workers.EventRecorder, advanced.EventsBulkSize, 1, logger),
		ImpressionSyncTask: tasks.NewRecordImpressionsTask(workers.ImpressionRecorder, 1, logger, advanced.ImpressionsBulkSize),
		TelemetrySyncTask:  tasks.NewRecordTelemetryTask(workers.TelemetryRecorder, 1, logger),
	}
	syncForTest := NewSynchronizer(advanced, splitTasks, workers, logger, nil)
	syncForTest.StartPeriodicDataRecording()
	time.Sleep(time.Millisecond * 1200)
	assert.Equal(t, int64(1), atomic.LoadInt64(&impressionsCalled))
	assert.Equal(t, int64(1), atomic.LoadInt64(&eventsCalled))
	assert.Equal(t, int64(1), atomic.LoadInt64(&statsCalled))
	syncForTest.StopPeriodicDataRecording()
	assert.Equal(t, int64(2), atomic.LoadInt64(&impressionsCalled))
	assert.Equal(t, int64(2), atomic.LoadInt64(&eventsCalled))
	assert.Equal(t, int64(2), atomic.LoadInt64(&statsCalled))
	splitMockStorage.AssertExpectations(t)
	appMonitorMock.AssertExpectations(t)
}

func TestSplitUpdateWorkerCNGreaterThanFFChange(t *testing.T) {
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitFetcher := &httpMocks.MockSplitFetcher{}
	splitAPI := api.SplitAPI{SplitFetcher: splitFetcher}
	splitMockStorage := &storageMock.SplitStorageMock{}
	splitMockStorage.On("ChangeNumber").Return(int64(2), nil).Once()
	segmentMockStorage := storageMock.MockSegmentStorage{}
	telemetryMockStorage := storageMock.MockTelemetryStorage{}
	appMonitorMock := &hcMock.ApplicationMonitorMock{}
	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}

	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	workers := Workers{
		SplitUpdater:   split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, appMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder, false, specs.FLAG_V1_3),
		SegmentUpdater: segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, appMonitorMock),
	}
	splitTasks := SplitTasks{
		SegmentSyncTask: tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 1, 1, 500, logger, appMonitorMock),
		SplitSyncTask:   tasks.NewFetchSplitsTask(workers.SplitUpdater, 1, logger),
	}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, splitTasks, workers, logger, nil)

	splitQueue := make(chan dtos.SplitChangeUpdate, 5000)
	splitWorker, _ := push.NewSplitUpdateWorker(splitQueue, syncForTest, logger)
	splitWorker.Start()

	// Testing Storage With Changenumber Greater Than FF
	splitQueue <- *dtos.NewSplitChangeUpdate(
		dtos.NewBaseUpdate(dtos.NewBaseMessage(0, "some"), 1), nil, nil,
	)

	time.Sleep(100 * time.Millisecond)
	assert.True(t, splitWorker.IsRunning(), "It should be running")

	splitFetcher.AssertExpectations(t)
	splitMockStorage.AssertExpectations(t)
	appMonitorMock.AssertExpectations(t)
	ruleBasedSegmentMockStorage.AssertExpectations(t)
}

/*
func TestSplitUpdateWorkerCNGreaterThanFFChange(t *testing.T) {
	var splitFetchCalled int64
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitAPI := api.SplitAPI{
		SplitFetcher: httpMocks.MockSplitFetcher{
			FetchCall: func(fetchOptions *service.FlagRequestParams) (*dtos.SplitChangesDTO, error) {
				atomic.AddInt64(&splitFetchCalled, 1)
				return nil, nil
			},
		},
	}
	splitMockStorage := storageMock.MockSplitStorage{
		ChangeNumberCall: func() (int64, error) {
			return 2, nil
		},
	}
	segmentMockStorage := storageMock.MockSegmentStorage{}
	telemetryMockStorage := storageMock.MockTelemetryStorage{}
	appMonitorMock := hcMock.MockApplicationMonitor{}

	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	ruleBasedSegmentMockStorage.On("ChangeNumber").Maybe().Return(-1)

	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}

	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	workers := Workers{
		SplitUpdater:   split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, appMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder),
		SegmentUpdater: segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, appMonitorMock),
	}
	splitTasks := SplitTasks{
		SegmentSyncTask: tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 1, 1, 500, logger, appMonitorMock),
		SplitSyncTask:   tasks.NewFetchSplitsTask(workers.SplitUpdater, 1, logger),
	}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, splitTasks, workers, logger, nil)

	splitQueue := make(chan dtos.SplitChangeUpdate, 5000)
	splitWorker, _ := push.NewSplitUpdateWorker(splitQueue, syncForTest, logger)
	splitWorker.Start()

	// Testing Storage With Changenumber Greater Than FF
	splitQueue <- *dtos.NewSplitChangeUpdate(
		dtos.NewBaseUpdate(dtos.NewBaseMessage(0, "some"), 1), nil, nil,
	)

	time.Sleep(300 * time.Millisecond)
	if !splitWorker.IsRunning() {
		t.Error("It should be running")
	}

	if c := atomic.LoadInt64(&splitFetchCalled); c != 0 {
		t.Error("should haven't been called. got: ", c)
	}
}

func TestSplitUpdateWorkerStorageCNEqualsFFCN(t *testing.T) {
	var splitFetchCalled int64
	var updateCalled int64
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitAPI := api.SplitAPI{
		SplitFetcher: httpMocks.MockSplitFetcher{
			FetchCall: func(fetchOptions *service.FlagRequestParams) (*dtos.SplitChangesDTO, error) {
				atomic.AddInt64(&splitFetchCalled, 1)
				return nil, nil
			},
		},
	}
	splitMockStorage := storageMock.MockSplitStorage{
		ChangeNumberCall: func() (int64, error) {
			return 2, nil
		},
		UpdateCall: func(toAdd []dtos.SplitDTO, toRemove []dtos.SplitDTO, changeNumber int64) {
			atomic.AddInt64(&updateCalled, 1)
		},
	}
	segmentMockStorage := storageMock.MockSegmentStorage{}
	telemetryMockStorage := storageMock.MockTelemetryStorage{}
	appMonitorMock := hcMock.MockApplicationMonitor{}

	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	ruleBasedSegmentMockStorage.On("ChangeNumber").Maybe().Return(-1)
	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}
	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	workers := Workers{
		SplitUpdater:   split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, appMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder),
		SegmentUpdater: segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, appMonitorMock),
	}
	splitTasks := SplitTasks{
		SegmentSyncTask: tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 1, 1, 500, logger, appMonitorMock),
		SplitSyncTask:   tasks.NewFetchSplitsTask(workers.SplitUpdater, 1, logger),
	}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, splitTasks, workers, logger, nil)

	splitQueue := make(chan dtos.SplitChangeUpdate, 5000)
	splitWorker, _ := push.NewSplitUpdateWorker(splitQueue, syncForTest, logger)
	splitWorker.Start()

	featureFlag := dtos.SplitDTO{ChangeNumber: 2, Status: split.Active}
	splitQueue <- *dtos.NewSplitChangeUpdate(
		dtos.NewBaseUpdate(dtos.NewBaseMessage(0, "some"), 2),
		common.Int64Ref(2), &featureFlag,
	)

	time.Sleep(300 * time.Millisecond)
	if !splitWorker.IsRunning() {
		t.Error("It should be running")
	}

	if c := atomic.LoadInt64(&splitFetchCalled); c != 0 {
		t.Error("should haven't been called. got: ", c)
	}
	if u := atomic.LoadInt64(&updateCalled); u != 0 {
		t.Error("should haven't been called. got: ", u)
	}
}

func TestSplitUpdateWorkerFFPcnEqualsFFNotNil(t *testing.T) {
	var splitFetchCalled int64
	var updateCalled int64
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitAPI := api.SplitAPI{
		SplitFetcher: httpMocks.MockSplitFetcher{
			FetchCall: func(fetchOptions *service.FlagRequestParams) (*dtos.SplitChangesDTO, error) {
				atomic.AddInt64(&splitFetchCalled, 1)
				return nil, nil
			},
		},
	}
	splitMockStorage := storageMock.MockSplitStorage{
		ChangeNumberCall: func() (int64, error) {
			return 2, nil
		},
		UpdateCall: func(toAdd []dtos.SplitDTO, toRemove []dtos.SplitDTO, changeNumber int64) {
			if changeNumber != 4 {
				t.Error("Wrong changeNumber")
			}
			atomic.AddInt64(&updateCalled, 1)
		},
	}
	segmentMockStorage := storageMock.MockSegmentStorage{}
	telemetryStorage, _ := inmemory.NewTelemetryStorage()
	appMonitorMock := hcMock.MockApplicationMonitor{}

	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	ruleBasedSegmentMockStorage.On("ChangeNumber").Maybe().Return(-1)
	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}

	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	workers := Workers{
		SplitUpdater:   split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryStorage, appMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder),
		SegmentUpdater: segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryStorage, appMonitorMock),
	}
	splitTasks := SplitTasks{
		SegmentSyncTask: tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 1, 1, 500, logger, appMonitorMock),
		SplitSyncTask:   tasks.NewFetchSplitsTask(workers.SplitUpdater, 1, logger),
	}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, splitTasks, workers, logger, nil)

	splitQueue := make(chan dtos.SplitChangeUpdate, 5000)
	splitWorker, _ := push.NewSplitUpdateWorker(splitQueue, syncForTest, logger)
	splitWorker.Start()

	featureFlag := dtos.SplitDTO{ChangeNumber: 4, Status: split.Active}
	splitQueue <- *dtos.NewSplitChangeUpdate(
		dtos.NewBaseUpdate(dtos.NewBaseMessage(0, "some"), 4),
		common.Int64Ref(2), &featureFlag,
	)

	time.Sleep(300 * time.Millisecond)
	if !splitWorker.IsRunning() {
		t.Error("It should be running")
	}

	if c := atomic.LoadInt64(&splitFetchCalled); c != 0 {
		t.Error("should haven't been called. got: ", c)
	}
	if u := atomic.LoadInt64(&updateCalled); u != 1 {
		t.Error("should have been called once. got: ", u)
	}
	updatesFromSSE := telemetryStorage.PopUpdatesFromSSE()
	if updatesFromSSE.Splits != 1 {
		t.Error("It should track 1 splitUpdate")
	}
}

func TestSplitUpdateWorkerGetCNFromStorageError(t *testing.T) {
	var splitFetchCalled int64
	var updateCalled int64
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitAPI := api.SplitAPI{
		SplitFetcher: httpMocks.MockSplitFetcher{
			FetchCall: func(fetchOptions *service.FlagRequestParams) (*dtos.SplitChangesDTO, error) {
				atomic.AddInt64(&splitFetchCalled, 1)
				if fetchOptions.ChangeNumber() != 0 {
					t.Error("Wrong changenumber passed")
				}
				return &dtos.SplitChangesDTO{
					FeatureFlags: dtos.FeatureFlagsDTO{Till: 2,
						Since:  2,
						Splits: []dtos.SplitDTO{}},
				}, nil
			},
		},
	}
	splitMockStorage := storageMock.MockSplitStorage{
		ChangeNumberCall: func() (int64, error) {
			return 0, errors.New("error getting change number")
		},
		UpdateCall: func(toAdd []dtos.SplitDTO, toRemove []dtos.SplitDTO, changeNumber int64) {
			atomic.AddInt64(&updateCalled, 1)
			if changeNumber != 2 {
				t.Error("changenumber should be 2")
			}
			if len(toAdd) != 0 {
				t.Error("toAdd should have one feature flag")
			}
			if len(toRemove) != 0 {
				t.Error("toRemove should be empty")
			}
		},
	}
	segmentMockStorage := storageMock.MockSegmentStorage{}
	telemetryMockStorage := storageMock.MockTelemetryStorage{
		RecordSyncLatencyCall:    func(resource int, latency time.Duration) {},
		RecordSuccessfulSyncCall: func(resource int, when time.Time) {},
	}
	hcMonitorMock := hcMock.MockApplicationMonitor{
		NotifyEventCall: func(counterType int) {},
	}

	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	ruleBasedSegmentMockStorage.On("ChangeNumber").Maybe().Return(-1)
	ruleBasedSegmentMockStorage.On("Update", mock.Anything, mock.Anything, mock.Anything).Maybe().Return(-1)

	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}

	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	workers := Workers{
		SplitUpdater:   split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, hcMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder),
		SegmentUpdater: segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, hcMonitorMock),
	}
	splitTasks := SplitTasks{
		SegmentSyncTask: tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 1, 1, 500, logger, hcMonitorMock),
		SplitSyncTask:   tasks.NewFetchSplitsTask(workers.SplitUpdater, 1, logger),
	}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, splitTasks, workers, logger, nil)

	splitQueue := make(chan dtos.SplitChangeUpdate, 5000)
	splitWorker, _ := push.NewSplitUpdateWorker(splitQueue, syncForTest, logger)
	splitWorker.Start()

	featureFlag := dtos.SplitDTO{ChangeNumber: 4, Status: split.Active}
	splitQueue <- *dtos.NewSplitChangeUpdate(
		dtos.NewBaseUpdate(dtos.NewBaseMessage(0, "some"), 4),
		common.Int64Ref(2), &featureFlag,
	)

	time.Sleep(300 * time.Millisecond)
	if !splitWorker.IsRunning() {
		t.Error("It should be running")
	}

	if c := atomic.LoadInt64(&splitFetchCalled); c != 1 {
		t.Error("should have been called once. got: ", c)
	}
	if u := atomic.LoadInt64(&updateCalled); u != 1 {
		t.Error("should have been called once. got: ", u)
	}
}

func TestSplitUpdateWorkerFFIsNil(t *testing.T) {
	var splitFetchCalled int64
	var updateCalled int64
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitAPI := api.SplitAPI{
		SplitFetcher: httpMocks.MockSplitFetcher{
			FetchCall: func(fetchOptions *service.FlagRequestParams) (*dtos.SplitChangesDTO, error) {
				atomic.AddInt64(&splitFetchCalled, 1)
				return &dtos.SplitChangesDTO{
					FeatureFlags: dtos.FeatureFlagsDTO{Till: 4,
						Since:  4,
						Splits: []dtos.SplitDTO{}},
				}, nil
			},
		},
	}
	splitMockStorage := storageMock.MockSplitStorage{
		ChangeNumberCall: func() (int64, error) {
			return 2, nil
		},
		UpdateCall: func(toAdd []dtos.SplitDTO, toRemove []dtos.SplitDTO, changeNumber int64) {
			if changeNumber != 4 {
				t.Error("It should be 4")
			}
			atomic.AddInt64(&updateCalled, 1)
		},
	}
	segmentMockStorage := storageMock.MockSegmentStorage{}
	telemetryMockStorage := storageMock.MockTelemetryStorage{
		RecordSyncLatencyCall:    func(resource int, latency time.Duration) {},
		RecordSuccessfulSyncCall: func(resource int, when time.Time) {},
	}
	hcMonitorMock := hcMock.MockApplicationMonitor{
		NotifyEventCall: func(counterType int) {},
	}
	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	ruleBasedSegmentMockStorage.On("ChangeNumber").Maybe().Return(-1)
	ruleBasedSegmentMockStorage.On("Update", mock.Anything, mock.Anything, mock.Anything).Maybe().Return(-1)

	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}

	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	workers := Workers{
		SplitUpdater:   split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, hcMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder),
		SegmentUpdater: segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, hcMonitorMock),
	}
	splitTasks := SplitTasks{
		SegmentSyncTask: tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 1, 1, 500, logger, hcMonitorMock),
		SplitSyncTask:   tasks.NewFetchSplitsTask(workers.SplitUpdater, 1, logger),
	}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, splitTasks, workers, logger, nil)

	splitQueue := make(chan dtos.SplitChangeUpdate, 5000)
	splitWorker, _ := push.NewSplitUpdateWorker(splitQueue, syncForTest, logger)
	splitWorker.Start()

	splitQueue <- *dtos.NewSplitChangeUpdate(
		dtos.NewBaseUpdate(dtos.NewBaseMessage(0, "some"), 4),
		common.Int64Ref(2), nil,
	)

	time.Sleep(300 * time.Millisecond)
	if !splitWorker.IsRunning() {
		t.Error("It should be running")
	}

	if c := atomic.LoadInt64(&splitFetchCalled); c != 1 {
		t.Error("should have been called once. got: ", c)
	}
	if u := atomic.LoadInt64(&updateCalled); u != 1 {
		t.Error("should have been called once. got: ", u)
	}
}

func TestSplitUpdateWorkerFFPcnDifferentStorageCN(t *testing.T) {
	var splitFetchCalled int64
	var updateCalled int64
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitAPI := api.SplitAPI{
		SplitFetcher: httpMocks.MockSplitFetcher{
			FetchCall: func(fetchOptions *service.FlagRequestParams) (*dtos.SplitChangesDTO, error) {
				atomic.AddInt64(&splitFetchCalled, 1)
				return &dtos.SplitChangesDTO{
					FeatureFlags: dtos.FeatureFlagsDTO{Till: 2,
						Since:  2,
						Splits: []dtos.SplitDTO{}},
				}, nil
			},
		},
	}
	splitMockStorage := storageMock.MockSplitStorage{
		ChangeNumberCall: func() (int64, error) {
			return 1, nil
		},
		UpdateCall: func(toAdd []dtos.SplitDTO, toRemove []dtos.SplitDTO, changeNumber int64) {
			if changeNumber != 5 {
				t.Error("It should be 5")
			}
			atomic.AddInt64(&updateCalled, 1)
		},
	}
	segmentMockStorage := storageMock.MockSegmentStorage{}
	telemetryMockStorage := storageMock.MockTelemetryStorage{
		RecordSyncLatencyCall:    func(resource int, latency time.Duration) {},
		RecordSuccessfulSyncCall: func(resource int, when time.Time) {},
		RecordUpdatesFromSSECall: func(updateType int) {},
	}
	hcMonitorMock := hcMock.MockApplicationMonitor{
		NotifyEventCall: func(counterType int) {},
	}

	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	ruleBasedSegmentMockStorage.On("ChangeNumber").Maybe().Return(-1)
	ruleBasedSegmentMockStorage.On("Update", mock.Anything, mock.Anything, mock.Anything).Maybe().Return(-1)

	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}
	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	workers := Workers{
		SplitUpdater:   split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, hcMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder),
		SegmentUpdater: segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, hcMonitorMock),
	}
	splitTasks := SplitTasks{
		SegmentSyncTask: tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 1, 1, 500, logger, hcMonitorMock),
		SplitSyncTask:   tasks.NewFetchSplitsTask(workers.SplitUpdater, 1, logger),
	}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, splitTasks, workers, logger, nil)

	splitQueue := make(chan dtos.SplitChangeUpdate, 5000)
	splitWorker, _ := push.NewSplitUpdateWorker(splitQueue, syncForTest, logger)
	splitWorker.Start()

	featureFlag := dtos.SplitDTO{ChangeNumber: 4, Status: split.Active}
	splitQueue <- *dtos.NewSplitChangeUpdate(
		dtos.NewBaseUpdate(dtos.NewBaseMessage(0, "some"), 5),
		common.Int64Ref(2), &featureFlag,
	)

	time.Sleep(300 * time.Millisecond)
	if !splitWorker.IsRunning() {
		t.Error("It should be running")
	}

	if c := atomic.LoadInt64(&splitFetchCalled); c != 0 {
		t.Error("should have been called once. got: ", c)
	}
	if u := atomic.LoadInt64(&updateCalled); u != 1 {
		t.Error("should have been called once. got: ", u)
	}
}
*/

func TestLocalKill(t *testing.T) {
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitAPI := api.SplitAPI{}
	splitMockStorage := &storageMock.SplitStorageMock{}
	splitMockStorage.On("KillLocally", "split", "default_treatment", int64(123456789)).Return(nil)
	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}
	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}

	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	workers := Workers{
		SplitUpdater: split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, storageMock.MockTelemetryStorage{}, hcMock.MockApplicationMonitor{}, flagsets.NewFlagSetFilter(nil), ruleBuilder, false, specs.FLAG_V1_3),
	}
	splitTasks := SplitTasks{
		SplitSyncTask: tasks.NewFetchSplitsTask(workers.SplitUpdater, 1, logger),
	}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, splitTasks, workers, logger, nil)
	syncForTest.LocalKill("split", "default_treatment", 123456789)

	splitMockStorage.AssertExpectations(t)
}

func TestSplitUpdateWithReferencedSegments(t *testing.T) {
	// Should we move to Split Worker
	var segmentUpdateCalled int64
	var segmentFetchCalled int64
	var recordUpdateCall int64
	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitAPI := api.SplitAPI{
		SegmentFetcher: httpMocks.MockSegmentFetcher{
			FetchCall: func(name string, fetchOptions *service.SegmentRequestParams) (*dtos.SegmentChangesDTO, error) {
				atomic.AddInt64(&segmentFetchCalled, 1)
				assert.Equal(t, "segment1", name)
				validReqParams(t, fetchOptions)
				return &dtos.SegmentChangesDTO{
					Name:    name,
					Added:   []string{"some"},
					Removed: []string{},
					Since:   123,
					Till:    123,
				}, nil
			},
		}}
	splitMockStorage := &storageMock.SplitStorageMock{}
	splitMockStorage.On("ChangeNumber").Return(int64(1), nil).Once()
	splitMockStorage.On("Update", mock.Anything, mock.Anything, int64(2)).Return().Once()
	segmentMockStorage := storageMock.MockSegmentStorage{
		ChangeNumberCall: func(segmentName string) (int64, error) {
			if segmentName != "segment1" {
				t.Error("the segment name should be segment1")
			}
			return -1, nil

		},
		UpdateCall: func(name string, toAdd *set.ThreadUnsafeSet, toRemove *set.ThreadUnsafeSet, changeNumber int64) error {
			atomic.AddInt64(&segmentUpdateCalled, 1)
			assert.Equal(t, "segment1", name)
			return nil
		},
	}
	telemetryMockStorage := storageMock.MockTelemetryStorage{
		RecordUpdatesFromSSECall: func(updateType int) {
			atomic.AddInt64(&recordUpdateCall, 1)
		},
		RecordSuccessfulSyncCall: func(resource int, time time.Time) {},
		RecordSyncLatencyCall:    func(resource int, latency time.Duration) {},
	}
	appMonitorMock := &hcMock.ApplicationMonitorMock{}
	appMonitorMock.On("NotifyEvent", mock.Anything)
	ruleBasedSegmentMockStorage := &mocks.MockRuleBasedSegmentStorage{}

	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}

	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentMockStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	workers := Workers{
		SplitUpdater:      split.NewSplitUpdater(splitMockStorage, ruleBasedSegmentMockStorage, splitAPI.SplitFetcher, logger, telemetryMockStorage, appMonitorMock, flagsets.NewFlagSetFilter(nil), ruleBuilder, false, specs.FLAG_V1_3),
		SegmentUpdater:    segment.NewSegmentUpdater(splitMockStorage, segmentMockStorage, ruleBasedSegmentMockStorage, splitAPI.SegmentFetcher, logger, telemetryMockStorage, appMonitorMock),
		EventRecorder:     event.NewEventRecorderSingle(storageMock.MockEventStorage{}, splitAPI.EventRecorder, logger, dtos.Metadata{}, telemetryMockStorage),
		TelemetryRecorder: telemetry.NewTelemetrySynchronizer(telemetryMockStorage, nil, nil, nil, nil, dtos.Metadata{}, telemetryMockStorage),
	}
	splitTasks := SplitTasks{
		SegmentSyncTask: tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 10, 5, 50, logger, appMonitorMock),
	}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, splitTasks, workers, logger, nil)

	splitQueue := make(chan dtos.SplitChangeUpdate, 5000)
	splitWorker, _ := push.NewSplitUpdateWorker(splitQueue, syncForTest, logger)
	splitWorker.Start()

	featureFlag := dtos.SplitDTO{Name: "ff1", ChangeNumber: 2, Status: split.Active, Conditions: []dtos.ConditionDTO{{MatcherGroup: dtos.MatcherGroupDTO{Matchers: []dtos.MatcherDTO{
		{MatcherType: "IN_SEGMENT", UserDefinedSegment: &dtos.UserDefinedSegmentMatcherDataDTO{SegmentName: "segment1"}}}}}}}

	splitQueue <- *dtos.NewSplitChangeUpdate(
		dtos.NewBaseUpdate(dtos.NewBaseMessage(0, "some"), 2),
		common.Int64Ref(1), &featureFlag,
	)

	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, int64(1), atomic.LoadInt64(&segmentFetchCalled))
	assert.Equal(t, int64(1), atomic.LoadInt64(&segmentUpdateCalled))
	assert.Equal(t, int64(1), atomic.LoadInt64(&recordUpdateCall))
	splitMockStorage.AssertExpectations(t)
	appMonitorMock.AssertExpectations(t)
	ruleBasedSegmentMockStorage.AssertExpectations(t)
}

func TestSynchronizeFeatureFlagsReturnsErrorForNilResult(t *testing.T) {
	var nilResult *split.UpdateResult
	httpError := &dtos.HTTPError{Code: http.StatusServiceUnavailable}
	ffChange := &dtos.SplitChangeUpdate{}
	splitUpdater := &syncMocks.SplitUpdaterMock{}
	splitUpdater.On("SynchronizeFeatureFlags", ffChange).Return(nilResult, httpError).Once()
	segmentUpdater := &syncMocks.SegmentUpdaterMock{}
	largeSegmentUpdater := &syncMocks.LargeSegmentUpdaterMock{}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, Workers{
		SplitUpdater:        splitUpdater,
		SegmentUpdater:      segmentUpdater,
		LargeSegmentUpdater: largeSegmentUpdater,
	}, logging.NewLogger(&logging.LoggerOptions{}), nil)

	err := syncForTest.SynchronizeFeatureFlags(ffChange)

	assert.Same(t, httpError, err)
	splitUpdater.AssertExpectations(t)
	assert.Empty(t, segmentUpdater.Calls)
	assert.Empty(t, largeSegmentUpdater.Calls)
}

func TestSynchronizeFeatureFlagsSynchronizesReferencesOnError(t *testing.T) {
	testCases := []struct {
		name              string
		segmentError      error
		largeSegmentError error
	}{
		{name: "successful downstream updates"},
		{
			name:              "downstream errors do not replace split error",
			segmentError:      errors.New("segment update failed"),
			largeSegmentError: errors.New("large segment update failed"),
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			expectedError := errors.New("split update failed")
			ffChange := &dtos.SplitChangeUpdate{}
			result := &split.UpdateResult{
				ReferencedSegments:      []string{"segment1"},
				ReferencedLargeSegments: []string{"large1"},
			}
			splitUpdater := &syncMocks.SplitUpdaterMock{}
			splitUpdater.On("SynchronizeFeatureFlags", ffChange).Return(result, expectedError).Once()
			segmentUpdater := &syncMocks.SegmentUpdaterMock{}
			var segmentCalls int32
			segmentUpdater.On("IsSegmentCached").Return(false).Once()
			segmentUpdater.On("SynchronizeSegment", "segment1", (*int64)(nil)).
				Run(func(args mock.Arguments) { atomic.AddInt32(&segmentCalls, 1) }).
				Return(&segment.UpdateResult{}, testCase.segmentError).Once()
			largeSegmentUpdater := &syncMocks.LargeSegmentUpdaterMock{}
			var largeSegmentCalls int32
			largeSegmentUpdater.On("IsCached", "large1").Return(false).Once()
			largeSegmentUpdater.On("SynchronizeLargeSegment", "large1", (*int64)(nil)).
				Run(func(args mock.Arguments) { atomic.AddInt32(&largeSegmentCalls, 1) }).
				Return((*int64)(nil), testCase.largeSegmentError).Once()
			syncForTest := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, Workers{
				SplitUpdater:        splitUpdater,
				SegmentUpdater:      segmentUpdater,
				LargeSegmentUpdater: largeSegmentUpdater,
			}, logging.NewLogger(&logging.LoggerOptions{}), nil)

			err := syncForTest.SynchronizeFeatureFlags(ffChange)

			assert.Same(t, expectedError, err)
			assert.Eventually(t, func() bool {
				return atomic.LoadInt32(&segmentCalls) == 1 && atomic.LoadInt32(&largeSegmentCalls) == 1
			}, 2*time.Second, 10*time.Millisecond)
			segmentUpdater.AssertNumberOfCalls(t, "SynchronizeSegment", 1)
			largeSegmentUpdater.AssertNumberOfCalls(t, "SynchronizeLargeSegment", 1)
			splitUpdater.AssertExpectations(t)
			segmentUpdater.AssertExpectations(t)
			largeSegmentUpdater.AssertExpectations(t)
		})
	}
}

func TestSynchronizeFeatureFlagsHandlesNilResult(t *testing.T) {
	var nilResult *split.UpdateResult
	ffChange := &dtos.SplitChangeUpdate{}
	splitUpdater := &syncMocks.SplitUpdaterMock{}
	splitUpdater.On("SynchronizeFeatureFlags", ffChange).Return(nilResult, nil).Once()
	segmentUpdater := &syncMocks.SegmentUpdaterMock{}
	largeSegmentUpdater := &syncMocks.LargeSegmentUpdaterMock{}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, Workers{
		SplitUpdater:        splitUpdater,
		SegmentUpdater:      segmentUpdater,
		LargeSegmentUpdater: largeSegmentUpdater,
	}, logging.NewLogger(&logging.LoggerOptions{}), nil)

	err := syncForTest.SynchronizeFeatureFlags(ffChange)

	assert.NoError(t, err)
	splitUpdater.AssertExpectations(t)
	assert.Empty(t, segmentUpdater.Calls)
	assert.Empty(t, largeSegmentUpdater.Calls)
}

func TestSynchronizeFeatureFlagsHandlesEmptyResult(t *testing.T) {
	ffChange := &dtos.SplitChangeUpdate{}
	splitUpdater := &syncMocks.SplitUpdaterMock{}
	splitUpdater.On("SynchronizeFeatureFlags", ffChange).Return(&split.UpdateResult{}, nil).Once()
	segmentUpdater := &syncMocks.SegmentUpdaterMock{}
	largeSegmentUpdater := &syncMocks.LargeSegmentUpdaterMock{}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, Workers{
		SplitUpdater:        splitUpdater,
		SegmentUpdater:      segmentUpdater,
		LargeSegmentUpdater: largeSegmentUpdater,
	}, logging.NewLogger(&logging.LoggerOptions{}), nil)

	err := syncForTest.SynchronizeFeatureFlags(ffChange)

	assert.NoError(t, err)
	splitUpdater.AssertExpectations(t)
	assert.Empty(t, segmentUpdater.Calls)
	assert.Empty(t, largeSegmentUpdater.Calls)
}

func TestSynchronizeFeatureFlagsAfterError(t *testing.T) {
	var nilResult *split.UpdateResult
	httpError := &dtos.HTTPError{Code: http.StatusServiceUnavailable}
	ffChange := &dtos.SplitChangeUpdate{}
	splitUpdater := &syncMocks.SplitUpdaterMock{}
	splitUpdater.On("SynchronizeFeatureFlags", ffChange).Return(nilResult, httpError).Once()
	splitUpdater.On("SynchronizeFeatureFlags", ffChange).Return(&split.UpdateResult{}, nil).Once()
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, Workers{
		SplitUpdater: splitUpdater,
	}, logging.NewLogger(&logging.LoggerOptions{}), nil)

	err := syncForTest.SynchronizeFeatureFlags(ffChange)
	assert.Same(t, httpError, err)
	err = syncForTest.SynchronizeFeatureFlags(ffChange)
	assert.NoError(t, err)

	splitUpdater.AssertExpectations(t)
	splitUpdater.AssertNumberOfCalls(t, "SynchronizeFeatureFlags", 2)
}

func TestSynchronizeFeatureFlagsHTTP503(t *testing.T) {
	var requestCount int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requestCount, 1)
		assert.Equal(t, "/splitChanges", r.URL.Path)
		assert.Equal(t, "-1", r.URL.Query().Get("since"))
		assert.Equal(t, "-1", r.URL.Query().Get("rbSince"))
		assert.Equal(t, specs.FLAG_V1_3, r.URL.Query().Get("s"))
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitStorage := &storageMock.SplitStorageMock{}
	splitStorage.On("ChangeNumber").Return(int64(-1), nil).Once()
	ruleBasedSegmentStorage := &mocks.MockRuleBasedSegmentStorage{}
	largeSegmentStorage := &mocks.MockLargeSegmentStorage{}
	var syncErrorCount int32
	telemetryStorage := storageMock.MockTelemetryStorage{
		RecordSyncErrorCall: func(resource, status int) {
			atomic.AddInt32(&syncErrorCount, 1)
			assert.Equal(t, telemetry.SplitSync, resource)
			assert.Equal(t, http.StatusServiceUnavailable, status)
		},
	}
	appMonitor := &hcMock.ApplicationMonitorMock{}
	appMonitor.On("NotifyEvent", mock.Anything).Return().Once()
	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentStorage, largeSegmentStorage, goClientFeatureFlagsRules, goClientRuleBasedSegmentRules, logger, nil)
	fetcher := api.NewHTTPSplitFetcher("", conf.AdvancedConfig{
		SdkURL:      server.URL,
		HTTPTimeout: 5,
	}, logger, dtos.Metadata{})
	splitUpdater := split.NewSplitUpdater(splitStorage, ruleBasedSegmentStorage, fetcher, logger, telemetryStorage, appMonitor, flagsets.NewFlagSetFilter(nil), ruleBuilder, true, specs.FLAG_V1_3)
	segmentUpdater := &syncMocks.SegmentUpdaterMock{}
	largeSegmentUpdater := &syncMocks.LargeSegmentUpdaterMock{}
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, Workers{
		SplitUpdater:        splitUpdater,
		SegmentUpdater:      segmentUpdater,
		LargeSegmentUpdater: largeSegmentUpdater,
	}, logger, nil)
	ffChange := dtos.NewSplitChangeUpdate(
		dtos.NewBaseUpdate(dtos.NewBaseMessage(0, "some"), 2),
		common.Int64Ref(-1),
		nil,
	)

	err := syncForTest.SynchronizeFeatureFlags(ffChange)

	var httpError *dtos.HTTPError
	if assert.ErrorAs(t, err, &httpError) {
		assert.Equal(t, http.StatusServiceUnavailable, httpError.Code)
	}
	assert.Equal(t, int32(1), atomic.LoadInt32(&requestCount))
	assert.Equal(t, int32(1), atomic.LoadInt32(&syncErrorCount))
	assert.Empty(t, segmentUpdater.Calls)
	assert.Empty(t, largeSegmentUpdater.Calls)
	splitStorage.AssertExpectations(t)
	appMonitor.AssertExpectations(t)
}

func TestSynchronizeFeatureFlagsPartialPage503(t *testing.T) {
	pageOne := dtos.RuleChangesDTO{
		FeatureFlags: dtos.FeatureFlagsDTO{
			Since: -1,
			Till:  10,
			Splits: []dtos.SplitDTO{{
				Name:            "featureFlag1",
				ChangeNumber:    10,
				Status:          split.Active,
				TrafficTypeName: "user",
				Conditions: []dtos.ConditionDTO{{MatcherGroup: dtos.MatcherGroupDTO{Matchers: []dtos.MatcherDTO{
					{MatcherType: "IN_SEGMENT", UserDefinedSegment: &dtos.UserDefinedSegmentMatcherDataDTO{SegmentName: "segment1"}},
					{MatcherType: "IN_LARGE_SEGMENT", UserDefinedLargeSegment: &dtos.UserDefinedLargeSegmentMatcherDataDTO{LargeSegmentName: "large1"}},
				}}}},
			}},
		},
		RuleBasedSegments: dtos.RuleBasedSegmentsDTO{
			Since: -1,
			Till:  10,
			RuleBasedSegments: []dtos.RuleBasedSegmentDTO{{
				Name:            "ruleBasedSegment1",
				ChangeNumber:    10,
				Status:          split.Active,
				TrafficTypeName: "user",
				Conditions: []dtos.RuleBasedConditionDTO{{MatcherGroup: dtos.MatcherGroupDTO{Matchers: []dtos.MatcherDTO{
					{MatcherType: "IN_SEGMENT", UserDefinedSegment: &dtos.UserDefinedSegmentMatcherDataDTO{SegmentName: "segment2"}},
				}}}},
			}},
		},
	}
	terminalPage := dtos.RuleChangesDTO{
		FeatureFlags:      dtos.FeatureFlagsDTO{Since: 20, Till: 20, Splits: []dtos.SplitDTO{}},
		RuleBasedSegments: dtos.RuleBasedSegmentsDTO{Since: 20, Till: 20, RuleBasedSegments: []dtos.RuleBasedSegmentDTO{}},
	}

	var requestsMutex sync.Mutex
	requests := make([]string, 0, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/splitChanges", r.URL.Path)
		assert.Equal(t, specs.FLAG_V1_3, r.URL.Query().Get("s"))
		since := r.URL.Query().Get("since")
		rbSince := r.URL.Query().Get("rbSince")
		assert.Equal(t, since, rbSince)

		requestsMutex.Lock()
		requests = append(requests, since+"/"+rbSince)
		requestNumber := len(requests)
		requestsMutex.Unlock()

		switch requestNumber {
		case 1:
			assert.Equal(t, "-1", since)
			w.Header().Set("Content-Type", "application/json")
			assert.NoError(t, json.NewEncoder(w).Encode(pageOne))
		case 2:
			assert.Equal(t, "10", since)
			w.WriteHeader(http.StatusServiceUnavailable)
		case 3:
			assert.Equal(t, "10", since)
			w.Header().Set("Content-Type", "application/json")
			assert.NoError(t, json.NewEncoder(w).Encode(terminalPage))
		default:
			t.Errorf("unexpected splitChanges request %d", requestNumber)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer server.Close()

	logger := logging.NewLogger(&logging.LoggerOptions{})
	splitStorage := mutexmap.NewMMSplitStorage(flagsets.NewFlagSetFilter(nil))
	ruleBasedSegmentStorage := mutexmap.NewRuleBasedSegmentsStorage()
	largeSegmentStorage := mutexmap.NewLargeSegmentsStorage()
	telemetryStorage := storageMock.MockTelemetryStorage{
		RecordSyncErrorCall:      func(resource, status int) {},
		RecordSyncLatencyCall:    func(resource int, latency time.Duration) {},
		RecordSuccessfulSyncCall: func(resource int, when time.Time) {},
	}
	appMonitor := &hcMock.ApplicationMonitorMock{}
	appMonitor.On("NotifyEvent", mock.Anything).Return().Twice()
	featureFlagRules := append(goClientFeatureFlagsRules, constants.MatcherTypeInLargeSegment)
	ruleBuilder := grammar.NewRuleBuilder(nil, ruleBasedSegmentStorage, largeSegmentStorage, featureFlagRules, goClientRuleBasedSegmentRules, logger, nil)
	fetcher := api.NewHTTPSplitFetcher("", conf.AdvancedConfig{
		SdkURL:      server.URL,
		HTTPTimeout: 5,
	}, logger, dtos.Metadata{})
	splitUpdater := split.NewSplitUpdater(splitStorage, ruleBasedSegmentStorage, fetcher, logger, telemetryStorage, appMonitor, flagsets.NewFlagSetFilter(nil), ruleBuilder, false, specs.FLAG_V1_3)
	segmentUpdater := &syncMocks.SegmentUpdaterMock{}
	var segmentCalls int32
	segmentUpdater.On("IsSegmentCached").Return(false).Twice()
	segmentUpdater.On("SynchronizeSegment", "segment1", (*int64)(nil)).
		Run(func(args mock.Arguments) { atomic.AddInt32(&segmentCalls, 1) }).
		Return(&segment.UpdateResult{}, nil).Once()
	segmentUpdater.On("SynchronizeSegment", "segment2", (*int64)(nil)).
		Run(func(args mock.Arguments) { atomic.AddInt32(&segmentCalls, 1) }).
		Return(&segment.UpdateResult{}, nil).Once()
	largeSegmentUpdater := &syncMocks.LargeSegmentUpdaterMock{}
	var largeSegmentCalls int32
	largeSegmentUpdater.On("IsCached", "large1").Return(false).Once()
	largeSegmentUpdater.On("SynchronizeLargeSegment", "large1", (*int64)(nil)).
		Run(func(args mock.Arguments) { atomic.AddInt32(&largeSegmentCalls, 1) }).
		Return((*int64)(nil), nil).Once()
	syncForTest := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, Workers{
		SplitUpdater:        splitUpdater,
		SegmentUpdater:      segmentUpdater,
		LargeSegmentUpdater: largeSegmentUpdater,
	}, logger, nil)
	ffChange := dtos.NewSplitChangeUpdate(
		dtos.NewBaseUpdate(dtos.NewBaseMessage(0, "some"), 20),
		common.Int64Ref(-1),
		nil,
	)

	err := syncForTest.SynchronizeFeatureFlags(ffChange)

	var httpError *dtos.HTTPError
	if assert.ErrorAs(t, err, &httpError) {
		assert.Equal(t, http.StatusServiceUnavailable, httpError.Code)
	}
	changeNumber, changeNumberError := splitStorage.ChangeNumber()
	assert.NoError(t, changeNumberError)
	assert.Equal(t, int64(10), changeNumber)
	rbChangeNumber, rbChangeNumberError := ruleBasedSegmentStorage.ChangeNumber()
	assert.NoError(t, rbChangeNumberError)
	assert.Equal(t, int64(10), rbChangeNumber)
	assert.Eventually(t, func() bool {
		return atomic.LoadInt32(&segmentCalls) == 2 && atomic.LoadInt32(&largeSegmentCalls) == 1
	}, 2*time.Second, 10*time.Millisecond)
	requestsMutex.Lock()
	assert.Equal(t, []string{"-1/-1", "10/10"}, requests)
	requestsMutex.Unlock()

	err = syncForTest.SynchronizeFeatureFlags(ffChange)

	assert.NoError(t, err)
	changeNumber, changeNumberError = splitStorage.ChangeNumber()
	assert.NoError(t, changeNumberError)
	assert.Equal(t, int64(20), changeNumber)
	rbChangeNumber, rbChangeNumberError = ruleBasedSegmentStorage.ChangeNumber()
	assert.NoError(t, rbChangeNumberError)
	assert.Equal(t, int64(20), rbChangeNumber)
	segmentUpdater.AssertNumberOfCalls(t, "SynchronizeSegment", 2)
	largeSegmentUpdater.AssertNumberOfCalls(t, "SynchronizeLargeSegment", 1)
	requestsMutex.Lock()
	assert.Equal(t, []string{"-1/-1", "10/10", "10/10"}, requests)
	requestsMutex.Unlock()
	segmentUpdater.AssertExpectations(t)
	largeSegmentUpdater.AssertExpectations(t)
	appMonitor.AssertExpectations(t)
}

func TestSyncAllWithLargeSegmentLazyLoad(t *testing.T) {
	segmentUpdater := &syncMocks.SegmentUpdaterMock{}
	segmentUpdater.On("SynchronizeSegments").Return(map[string]segment.UpdateResult{}, nil).Once()
	splitUpdater := &syncMocks.SplitUpdaterMock{}
	splitUpdater.On("SynchronizeSplits", (*int64)(nil)).Return(&split.UpdateResult{}, nil).Once()
	lsUpdater := &syncMocks.LargeSegmentUpdaterMock{}
	lsUpdater.On("SynchronizeLargeSegments").Return(map[string]*int64{}, nil).Once()

	workers := Workers{
		SegmentUpdater:      segmentUpdater,
		SplitUpdater:        splitUpdater,
		LargeSegmentUpdater: lsUpdater,
	}

	cfn := conf.AdvancedConfig{
		LargeSegment: &conf.LargeSegmentConfig{
			Enable:   true,
			LazyLoad: true,
		},
	}

	sync := NewSynchronizer(cfn, SplitTasks{}, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)
	sync.SyncAll()
	time.Sleep(100 * time.Millisecond)
	segmentUpdater.AssertExpectations(t)
	splitUpdater.AssertExpectations(t)
	lsUpdater.AssertExpectations(t)
}

func TestSyncAllWithLargeSegmentLazyLoadFalse(t *testing.T) {
	segmentUpdater := &syncMocks.SegmentUpdaterMock{}
	segmentUpdater.On("SynchronizeSegments").Return(map[string]segment.UpdateResult{}, nil).Once()
	splitUpdater := &syncMocks.SplitUpdaterMock{}
	splitUpdater.On("SynchronizeSplits", (*int64)(nil)).Return(&split.UpdateResult{}, nil).Once()
	lsUpdater := &syncMocks.LargeSegmentUpdaterMock{}
	lsUpdater.On("SynchronizeLargeSegments").Return(map[string]*int64{}, nil).Once()
	workers := Workers{
		SegmentUpdater:      segmentUpdater,
		SplitUpdater:        splitUpdater,
		LargeSegmentUpdater: lsUpdater,
	}
	splitTasks := SplitTasks{}
	cfn := conf.AdvancedConfig{
		LargeSegment: &conf.LargeSegmentConfig{
			Enable:   true,
			LazyLoad: false,
		},
	}
	sync := NewSynchronizer(cfn, splitTasks, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)
	sync.SyncAll()

	segmentUpdater.AssertExpectations(t)
	splitUpdater.AssertExpectations(t)
	lsUpdater.AssertExpectations(t)
}

func TestSynchronizeLargeSegment(t *testing.T) {
	lsName := "ls_test"

	var cn *int64
	var lsUpdater syncMocks.LargeSegmentUpdaterMock
	lsUpdater.On("SynchronizeLargeSegment", lsName, (*int64)(nil)).Return(cn, nil).Once()

	workers := Workers{LargeSegmentUpdater: &lsUpdater}
	sync := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)

	err := sync.SynchronizeLargeSegment(lsName, nil)
	assert.Nil(t, err)

	lsUpdater.AssertExpectations(t)
}

func TestSynchronizeLargeSegmentWithoutUpdaters(t *testing.T) {
	lsName := "ls_test"
	var lsUpdater syncMocks.LargeSegmentUpdaterMock
	workers := Workers{}
	sync := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)
	err := sync.SynchronizeLargeSegment(lsName, nil)
	assert.Nil(t, err)
	lsUpdater.AssertExpectations(t)
}

func TestSynchronizeLargeSegmentsWithoutUpdaters(t *testing.T) {
	var lsUpdater syncMocks.LargeSegmentUpdaterMock
	workers := Workers{}
	sync := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)
	err := sync.(*SynchronizerImpl).synchronizeLargeSegments()
	assert.Nil(t, err)
	lsUpdater.AssertExpectations(t)
}

func TestFilterCachedLargeSegmentsWithoutUpdater(t *testing.T) {
	lsNames := []string{"ls1", "ls2", "ls3"}
	var lsUpdater syncMocks.LargeSegmentUpdaterMock
	workers := Workers{}
	sync := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)
	filtered := sync.(*SynchronizerImpl).filterCachedLargeSegments(lsNames)
	assert.Empty(t, filtered)
	lsUpdater.AssertExpectations(t)
}

func TestFilterCachedLargeSegments(t *testing.T) {
	lsNames := []string{"ls1", "ls2", "ls3"}
	var lsUpdater syncMocks.LargeSegmentUpdaterMock
	lsUpdater.On("IsCached", "ls1").Return(true).Once()
	lsUpdater.On("IsCached", "ls2").Return(false).Once()
	lsUpdater.On("IsCached", "ls3").Return(true).Once()
	workers := Workers{
		LargeSegmentUpdater: &lsUpdater,
	}
	sync := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)

	filtered := sync.(*SynchronizerImpl).filterCachedLargeSegments(lsNames)
	assert.Len(t, filtered, 1)
	assert.Equal(t, "ls2", filtered[0])

	lsUpdater.AssertExpectations(t)
}

func TestSynchronizeLargeSegmentsAfterSplitSync(t *testing.T) {
	lsNames := []string{"ls1", "ls2", "ls3"}
	var cn *int64
	var lsUpdater syncMocks.LargeSegmentUpdaterMock
	lsUpdater.On("SynchronizeLargeSegment", "ls1", (*int64)(nil)).Return(cn, nil).Once()
	lsUpdater.On("SynchronizeLargeSegment", "ls2", (*int64)(nil)).Return(cn, nil).Once()
	lsUpdater.On("SynchronizeLargeSegment", "ls3", (*int64)(nil)).Return(cn, nil).Once()
	lsUpdater.On("IsCached", "ls1").Return(false).Once()
	lsUpdater.On("IsCached", "ls2").Return(false).Once()
	lsUpdater.On("IsCached", "ls3").Return(false).Once()
	workers := Workers{
		LargeSegmentUpdater: &lsUpdater,
	}
	sync := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)
	sync.(*SynchronizerImpl).synchronizeLargeSegmentsAfterSplitSync(lsNames)
	time.Sleep(time.Millisecond * 1000)
	lsUpdater.AssertExpectations(t)
}

func TestStartAndStopFetchingWithLargeSegmentTask(t *testing.T) {
	logger := logging.NewLogger(&logging.LoggerOptions{})
	advanced := conf.AdvancedConfig{
		SegmentQueueSize: 50,
		SegmentWorkers:   5,
		LargeSegment: &conf.LargeSegmentConfig{
			Enable:    true,
			QueueSize: 10,
			Workers:   5,
		},
	}

	var segmentUpdater syncMocks.SegmentUpdaterMock
	segmentUpdater.On("SegmentNames").Return(set.NewSet("segment1", "segment2").List()).Once()
	segmentUpdater.On("SynchronizeSegment", "segment1", (*int64)(nil)).Return(map[string]segment.UpdateResult{}, nil).Once()
	segmentUpdater.On("SynchronizeSegment", "segment2", (*int64)(nil)).Return(map[string]segment.UpdateResult{}, nil).Once()

	var splitUpdater syncMocks.SplitUpdaterMock
	splitUpdater.On("SynchronizeSplits", (*int64)(nil)).Return(&split.UpdateResult{}, nil).Once()

	var cn *int64
	var lsUpdater syncMocks.LargeSegmentUpdaterMock
	lsUpdater.On("SynchronizeLargeSegment", "ls1", (*int64)(nil)).Return(cn, nil).Once()
	lsUpdater.On("SynchronizeLargeSegment", "ls2", (*int64)(nil)).Return(cn, nil).Once()
	lsUpdater.On("SynchronizeLargeSegment", "ls3", (*int64)(nil)).Return(cn, nil).Once()

	workers := Workers{
		LargeSegmentUpdater: &lsUpdater,
		SplitUpdater:        &splitUpdater,
		SegmentUpdater:      &segmentUpdater,
	}
	splitMockStorage := &storageMock.SplitStorageMock{}
	splitMockStorage.On("LargeSegmentNames").Return(set.NewSet("ls1", "ls2", "ls3")).Once()
	appMonitorMock := &hcMock.ApplicationMonitorMock{}
	appMonitorMock.On("NotifyEvent", mock.Anything)
	splitTasks := SplitTasks{
		SegmentSyncTask:      tasks.NewFetchSegmentsTask(workers.SegmentUpdater, 1, advanced.SegmentWorkers, advanced.SegmentQueueSize, logger, appMonitorMock),
		SplitSyncTask:        tasks.NewFetchSplitsTask(workers.SplitUpdater, 1, logger),
		LargeSegmentSyncTask: tasks.NewFetchLargeSegmentsTask(workers.LargeSegmentUpdater, splitMockStorage, 1, advanced.LargeSegment.Workers, advanced.LargeSegment.QueueSize, logger, appMonitorMock),
	}
	sync := NewSynchronizer(conf.AdvancedConfig{}, splitTasks, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)

	sync.StartPeriodicFetching()
	time.Sleep(time.Millisecond * 2200)

	segmentUpdater.AssertExpectations(t)
	splitUpdater.AssertExpectations(t)
	lsUpdater.AssertExpectations(t)
	splitMockStorage.AssertExpectations(t)
	appMonitorMock.AssertExpectations(t)

	sync.StopPeriodicFetching()
}

func TestDataFlusher(t *testing.T) {
	queue := make(chan string, 1)

	var impRecorder syncMocks.ImpressionRecorderMock
	impRecorder.On("SynchronizeImpressions", int64(10)).Return(nil).Once()

	var eventRecorder syncMocks.EventRecorderMock
	eventRecorder.On("SynchronizeEvents", int64(20)).Return(nil).Once()

	workers := Workers{
		ImpressionRecorder: &impRecorder,
		EventRecorder:      &eventRecorder,
	}
	sync := NewSynchronizer(conf.AdvancedConfig{
		ImpressionsBulkSize: 10,
		EventsBulkSize:      20,
	}, SplitTasks{}, workers, logging.NewLogger(&logging.LoggerOptions{}), queue)
	go sync.(*SynchronizerImpl).dataFlusher()

	queue <- "EVENTS_FULL"
	queue <- "IMPRESSIONS_FULL"
	time.Sleep(time.Millisecond * 1000)

	impRecorder.AssertExpectations(t)
	eventRecorder.AssertExpectations(t)
}

func TestSynchronizeLargeSegmentUpdate(t *testing.T) {
	dto := &dtos.LargeSegmentRFDResponseDTO{
		Name: "ls1",
	}

	var cn *int64
	var lsUpdater syncMocks.LargeSegmentUpdaterMock
	lsUpdater.On("SynchronizeLargeSegmentUpdate", dto).Return(cn, nil).Once()
	lsUpdater.On("IsCached", "ls1").Return(true).Once()

	workers := Workers{
		LargeSegmentUpdater: &lsUpdater,
	}
	sync := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)

	err := sync.SynchronizeLargeSegmentUpdate(dto)
	assert.Nil(t, err)

	lsUpdater.AssertExpectations(t)
}

func TestSynchronizeLargeSegmentUpdateNotCached(t *testing.T) {
	dto := &dtos.LargeSegmentRFDResponseDTO{
		Name: "ls1",
	}

	var lsUpdater syncMocks.LargeSegmentUpdaterMock
	lsUpdater.On("IsCached", "ls1").Return(false).Once()

	workers := Workers{
		LargeSegmentUpdater: &lsUpdater,
	}
	sync := NewSynchronizer(conf.AdvancedConfig{}, SplitTasks{}, workers, logging.NewLogger(&logging.LoggerOptions{}), nil)

	err := sync.SynchronizeLargeSegmentUpdate(dto)
	assert.Nil(t, err)

	lsUpdater.AssertExpectations(t)
}
