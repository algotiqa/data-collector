//=============================================================================
//===
//=== Copyright (C) 2026-present Andrea Carboni
//===
//=== This source code is licensed under the Elastic License 2.0 (ELv2) available at:
//=== https://github.com/algotiqa/docs/blob/main/LICENSE.md
//=== By using this file, you agree to the terms and conditions of that license.
//=============================================================================

package invloader

import (
	"errors"
	"log/slog"
	"time"

	"github.com/algotiqa/core/dbms"
	"github.com/algotiqa/core/msg"
	"github.com/algotiqa/data-collector/pkg/app"
	"github.com/algotiqa/data-collector/pkg/core/jobmanager"
	"github.com/algotiqa/data-collector/pkg/db"
	"github.com/algotiqa/data-collector/pkg/platform"
	"gorm.io/gorm"
)

//=============================================================================

var syncTicker *time.Ticker

//=============================================================================

func InitSync(cfg *app.Config) *time.Ticker {
	syncTicker = time.NewTicker(24 * time.Hour * 30)

	go func() {
		time.Sleep(10 * time.Second)
		runSync()

		for range syncTicker.C {
			runSync()
		}
	}()

	return syncTicker
}

//=============================================================================
//===
//=== Sync delta loader
//===
//=============================================================================

func runSync() {
	products, err := getDataProductsToUpdate()
	if err != nil {
		slog.Error("Cannot retrieve data products to update", "error", err)
		return
	}

	for _, dp := range *products {
		syncDataProduct(&dp)
	}
}

//=============================================================================

func getDataProductsToUpdate() (*[]db.DataProduct, error) {
	var list *[]db.DataProduct

	err := dbms.RunInTransaction(func(tx *gorm.DB) error {
		var err error
		list, err = db.GetDataProductsToUpdate(tx, 1000)
		return err
	})

	return list, err
}

//=============================================================================

func syncDataProduct(dp *db.DataProduct) {
	slog.Info("syncDataProduct: Start loading inventory for product", "user", dp.Username, "connection", dp.ConnectionCode, "symbol", dp.Symbol)

	instruments, err := platform.GetInstruments(dp.Username, dp.ConnectionCode, dp.Symbol)

	var jobs []*jobmanager.ScheduledJob

	if err != nil {
		err = errors.New("Cannot get instruments from root : " + err.Error())
	} else {
		list := convertInstruments(dp.Id, instruments)

		err = dbms.RunInTransaction(func(tx *gorm.DB) error {
			dbInstruments,errDb := db.GetDataInstrumentsByProductId(tx, dp.Id)
			if errDb != nil {
				err = errors.New("Cannot get db instruments for data product : " + err.Error())
			} else {
				dbInstrMap := calcMap(dbInstruments)

				jobs, err = addDataInstruments(tx, dp, list, dbInstrMap)
				if err != nil {
					return errors.New("Cannot add new data instruments : " + err.Error())
				}

				err = db.UpdateDataProductLastSync(tx, dp.Id, time.Now())
				if err == nil {
					err = msg.SendEventByCode(dp.Username, "dc.dataProduct.syncInstruments", map[string]any{
						"root"       : dp.Symbol,
						"instruments": getInstrumentList(jobs),
					}, tx)
				}
			}

			return err
		})
	}

	//--- Ending process

	if err != nil {
		slog.Error("syncDataProduct: Operation aborted", "user", dp.Username, "connection", dp.ConnectionCode, "symbol", dp.Symbol, "error", err.Error())
	} else {
		jobmanager.AddScheduledJobs(jobs)
		slog.Info("syncDataProduct: End syncing inventory for product", "user", dp.Username, "connection", dp.ConnectionCode, "symbol", dp.Symbol, "instruments", len(jobs))
	}
}

//=============================================================================

func calcMap(list *[]db.DataInstrument) map[string]bool {
	dbMap := make(map[string]bool)

	for _, di := range *list {
		dbMap[di.Symbol] = true
	}

	return dbMap
}

//=============================================================================

func getInstrumentList(jobs []*jobmanager.ScheduledJob) string {
	var res string

	for _, j := range jobs {
		if res != "" {
			res = res +", "
		}

		res = res + j.Symbol()
	}

	return res
}

//=============================================================================
