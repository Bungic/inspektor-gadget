// Copyright 2026 The Inspektor Gadget authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package combiner

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/inspektor-gadget/inspektor-gadget/pkg/datasource"
	gadgetcontext "github.com/inspektor-gadget/inspektor-gadget/pkg/gadget-context"
	"github.com/inspektor-gadget/inspektor-gadget/pkg/gadget-service/api"
	"github.com/inspektor-gadget/inspektor-gadget/pkg/operators"
	"github.com/inspektor-gadget/inspektor-gadget/pkg/operators/simple"
	"github.com/inspektor-gadget/inspektor-gadget/pkg/runtime"
)

// TestEmitOnStop checks that data received from the targets isn't lost when the
// gadget is stopped before the combiner emitted it.
func TestEmitOnStop(t *testing.T) {
	tests := map[string]struct {
		interval string
		// packets each target sent before the gadget is stopped
		packets  [][]uint32
		expected []uint32
	}{
		"before the interval ends": {
			interval: "1h",
			packets:  [][]uint32{{1, 2}, {3}},
			expected: []uint32{1, 2, 3},
		},
		"without interval": {
			interval: "0s",
			packets:  [][]uint32{{1, 2}, {3}},
			expected: []uint32{1, 2, 3},
		},
		"without interval, data from one target only": {
			interval: "0s",
			packets:  [][]uint32{{1, 2}},
			expected: []uint32{1, 2},
		},
		"no data": {
			interval: "1h",
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var ds datasource.DataSource
			var field datasource.FieldAccessor
			var received []uint32

			targets := simple.New("targets",
				simple.WithPriority(Priority-1),
				simple.OnInit(func(gadgetCtx operators.GadgetContext) error {
					var err error
					ds, err = gadgetCtx.RegisterDataSource(datasource.TypeArray, "foo")
					require.NoError(t, err)
					ds.AddAnnotation(api.FetchIntervalAnnotation, test.interval)
					ds.AddAnnotation(api.FetchCountAnnotation, "0")
					field, err = ds.AddField("value", api.Kind_Uint32)
					return err
				}),
				simple.OnStart(func(operators.GadgetContext) error {
					for _, values := range test.packets {
						packet, err := ds.NewPacketArray()
						require.NoError(t, err)
						for _, value := range values {
							data := packet.New()
							require.NoError(t, field.PutUint32(data, value))
							packet.Append(data)
						}
						require.NoError(t, ds.EmitAndRelease(packet))
					}
					cancel()
					return nil
				}),
			)
			consumer := simple.New("consumer",
				simple.WithPriority(Priority+1),
				simple.OnPreStart(func(gadgetCtx operators.GadgetContext) error {
					combined := gadgetCtx.GetDataSources()[DataSourcePrefix+"-foo"]
					require.NotNil(t, combined)
					value := combined.GetField("value")
					return combined.SubscribeArray(func(_ datasource.DataSource, data datasource.DataArray) error {
						for i := range data.Len() {
							v, err := value.Uint32(data.Get(i))
							require.NoError(t, err)
							received = append(received, v)
						}
						return nil
					}, 0)
				}),
			)

			gadgetCtx := gadgetcontext.New(ctx, "",
				gadgetcontext.WithDataOperators(targets, CombinerOperator, consumer))
			gadgetCtx.SetVar(runtime.NumRunTargets, 2)
			require.NoError(t, gadgetCtx.Run(api.ParamValues{}))

			assert.Equal(t, test.expected, received)
		})
	}
}
