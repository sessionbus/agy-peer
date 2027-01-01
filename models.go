// SPDX-License-Identifier: MIT

package agy

import (
	"context"
	"errors"
	"strings"

	"github.com/sessionbus/peer-common/modelcatalog"
)

func (*lane) Models(ctx context.Context) ([]string, error) {
	path, err := nativeExecutable()
	if err != nil {
		return nil, err
	}
	output, err := modelcatalog.Output(modelcatalog.Command(ctx, path, "models"))
	if err != nil {
		return nil, err
	}
	var models []string
	for line := range strings.SplitSeq(string(output), "\n") {
		if line == "" || line == "Fetching available models..." {
			continue
		}
		id, label, ok := strings.Cut(line, "\t")
		if !ok || id == "" || label == "" {
			return nil, errors.New("invalid Antigravity model catalog")
		}
		models = append(models, id)
	}
	if len(models) == 0 {
		return nil, errors.New("Antigravity returned no model catalog")
	}
	return models, nil
}
