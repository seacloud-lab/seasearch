/* Copyright 2022 Zinc Labs Inc. and Contributors
*
* Licensed under the Apache License, Version 2.0 (the "License");
* you may not use this file except in compliance with the License.
* You may obtain a copy of the License at
*
*     http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
 */

package index

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/zincsearch/zincsearch/pkg/catalog"
	zincerrors "github.com/zincsearch/zincsearch/pkg/errors"
	"github.com/zincsearch/zincsearch/pkg/meta"
	"github.com/zincsearch/zincsearch/pkg/store"
	"github.com/zincsearch/zincsearch/pkg/zutils"
)

// @Id GetSettings
// @Summary Get index settings
// @security BasicAuth
// @Tags    Index
// @Produce json
// @Param   index path  string  true  "Index"
// @Success 200 {object} map[string]interface{}
// @Failure 400 {object} meta.HTTPResponseError
// @Router /api/{index}/_settings [get]
func GetSettings(c *gin.Context) {
	indexName := c.Param("target")
	index, err := catalog.GetIndexMetadata(indexName)
	if err != nil {
		c.JSON(http.StatusBadRequest, meta.HTTPResponseError{Error: "index " + indexName + " does not exists"})
		return
	}

	settings := index.Settings
	if settings == nil {
		settings = new(meta.IndexSettings)
	}

	c.JSON(http.StatusOK, gin.H{index.Name: gin.H{"settings": settings}})
}

// @Id SetSettings
// @Summary Set index Settings
// @security BasicAuth
// @Tags    Index
// @Accept  json
// @Produce json
// @Param   index    path  string             true  "Index"
// @Param   settings body  meta.IndexSettings true  "Settings"
// @Success 200 {object} meta.HTTPResponse
// @Failure 400 {object} meta.HTTPResponseError
// @Failure 500 {object} meta.HTTPResponseError
// @Router /api/{index}/_settings [put]
func SetSettings(c *gin.Context) {
	indexName := c.Param("target")
	if indexName == "" {
		c.JSON(http.StatusBadRequest, meta.HTTPResponseError{Error: "index.name should be not empty"})
		return
	}

	var settings *meta.IndexSettings
	if err := zutils.GinBindJSON(c, &settings); err != nil {
		c.JSON(http.StatusBadRequest, meta.HTTPResponseError{Error: err.Error()})
		return
	}

	if settings == nil {
		c.JSON(http.StatusOK, meta.HTTPResponse{Message: "ok"})
		return
	}

	// Analysis settings (analyzers/tokenizers/filters) are frozen when an index
	// is created and cannot be modified or rebuilt after publication. Calling
	// store.Create directly avoids both check-then-create races and publishing
	// a default index via OpenOrCreate before applying settings:
	// - If the index does not exist, store.Create merges templates with the
	//   request settings, initializes analyzers, persists metadata, and
	//   publishes the index atomically under store locks.
	// - If it already exists (ErrIndexAlreadyExists), any non-empty analysis
	//   setting is rejected with 400, while an empty settings/analysis payload
	//   is a no-op 200 (IndexSettings currently only holds Analysis).
	index, err := store.Create(&meta.IndexSimple{Name: indexName, Settings: settings})
	if errors.Is(err, store.ErrIndexAlreadyExists) {
		analysis := settings.Analysis
		if analysis != nil && (len(analysis.Analyzer) > 0 || len(analysis.CharFilter) > 0 ||
			len(analysis.Tokenizer) > 0 || len(analysis.TokenFilter) > 0 || len(analysis.Filter) > 0) {
			c.JSON(http.StatusBadRequest, meta.HTTPResponseError{Error: "can't update analysis for existing index"})
			return
		}
		c.JSON(http.StatusOK, meta.HTTPResponse{Message: "ok"})
		return
	}
	if err != nil {
		if errors.Is(err, zincerrors.ErrIndexServerMismatch) {
			zutils.GinRenderJSON(c, http.StatusNotAcceptable, meta.HTTPResponseError{Error: err.Error()})
			return
		}
		code := http.StatusInternalServerError
		var configErr *zincerrors.Error
		if errors.As(err, &configErr) {
			code = http.StatusBadRequest
		}
		c.JSON(code, meta.HTTPResponseError{Error: err.Error()})
		return
	}
	defer index.Close()

	c.JSON(http.StatusOK, meta.HTTPResponse{Message: "ok"})
}
