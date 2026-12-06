//=============================================================================
//===
//=== Copyright (C) 2025-present Andrea Carboni
//===
//=== This source code is licensed under the Elastic License 2.0 (ELv2) available at:
//=== https://github.com/algotiqa/docs/blob/main/LICENSE.md
//=== By using this file, you agree to the terms and conditions of that license.
//=============================================================================

package invloader

import (
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/algotiqa/core/dbms"
	"github.com/algotiqa/core/msg"
	"github.com/algotiqa/data-collector/pkg/app"
	"github.com/algotiqa/data-collector/pkg/core/jobmanager"
	"github.com/algotiqa/data-collector/pkg/core/messaging/collector/rollover"
	"github.com/algotiqa/data-collector/pkg/db"
	"github.com/algotiqa/data-collector/pkg/platform"
	"github.com/algotiqa/types"
	"gorm.io/gorm"
)

//=============================================================================

const (
	DaysBack time.Duration = 180
)

//=============================================================================

var ticker *time.Ticker

//=============================================================================

func InitMain(cfg *app.Config) *time.Ticker {
	ticker = time.NewTicker(10 * time.Second)

	go func() {
		for range ticker.C {
			run()
		}
	}()

	return ticker
}

//=============================================================================

func CreateDownloadJob(di *db.DataInstrument, blk *db.DataBlock, priority int, dp *db.DataProduct) *db.DownloadJob {
	return &db.DownloadJob{
		DataInstrumentId: di.Id,
		DataBlockId     : blk.Id,
		LoadFrom        : calcLoadFrom(di.ExpirationDate),
		LoadTo          : calcLoadTo(di.ExpirationDate),
		CurrDay         : 0,
		TotDays         : int(DaysBack),
		Status          : db.DJStatusWaiting,
		Priority        : priority,
		ProductTimezone : dp.Timezone,
		Session         : dp.TradingSessionConfig,
	}
}

//=============================================================================
//===
//=== Inventory loader
//===
//=============================================================================

func run() {
	products, err := getDataProductsToWork()
	if err != nil {
		slog.Error("Cannot retrieve data products to work", "error", err)
		return
	}

	if len(*products) == 0 {
		return
	}

	for _, dp := range *products {
		processDataProduct(&dp)
	}
}

//=============================================================================

func getDataProductsToWork() (*[]db.DataProduct, error) {
	filter := map[string]any{}
	filter["supports_multiple_data"] = false
	filter["connected"]              = true
	filter["status"]                 = db.DPStatusFetchingInventory

	var list *[]db.DataProduct

	err := dbms.RunInTransaction(func(tx *gorm.DB) error {
		var err error
		list, err = db.GetDataProducts(tx, filter, 0, 1000)
		return err
	})

	return list, err
}

//=============================================================================

func processDataProduct(dp *db.DataProduct) {
	slog.Info("processDataProduct: Start loading inventory for product", "user", dp.Username, "connection", dp.ConnectionCode, "symbol", dp.Symbol)

	instruments, err := platform.GetInstruments(dp.Username, dp.ConnectionCode, dp.Symbol)

	var jobs []*jobmanager.ScheduledJob

	if err != nil {
		err = errors.New("Cannot get instruments from root : " + err.Error())
	} else {
		list := convertInstruments(dp.Id, instruments)

		err = dbms.RunInTransaction(func(tx *gorm.DB) error {
			jobs, err = addDataInstruments(tx, dp, list, nil)
			if err != nil {
				return errors.New("Cannot add new data instruments : " + err.Error())
			}

			err = addVirtualInstrument(tx, dp)
			if err == nil {
				err = db.UpdateDataProductFields(tx, dp.Id, db.DPStatusFetchingData)
				if err == nil {
					if len(jobs) == 0 {
						//--- If there are no new blocks/jobs to run then the product is ready and we
						//--- have to send a special message indicating this. If we don't send this message,
						//--- the recalc will never be triggered

						err = sendRollRecalcMessage(tx, dp.Id)
					}
				}
			}

			return err
		})
	}

	//--- Ending process

	if err != nil {
		slog.Error("processDataProduct: Operation aborted", "user", dp.Username, "connection", dp.ConnectionCode, "symbol", dp.Symbol, "error", err.Error())
	} else {
		jobmanager.AddScheduledJobs(jobs)
		slog.Info("processDataProduct: End loading inventory for product", "user", dp.Username, "connection", dp.ConnectionCode, "symbol", dp.Symbol, "instruments", len(instruments))
	}
}

//=============================================================================

func convertInstruments(dpId uint, instruments []platform.Instrument) []*db.DataInstrument {
	var list []*db.DataInstrument

	for _, instr := range instruments {
		di := db.DataInstrument{
			DataProductId:  dpId,
			Symbol:         instr.Name,
			Name:           instr.Description,
			ExpirationDate: instr.ExpirationDate,
			Continuous:     instr.Continuous,
			Month:          instr.Month,
		}

		list = append(list, &di)
	}

	return list
}

//=============================================================================

func addDataInstruments(tx *gorm.DB, dp *db.DataProduct, instruments []*db.DataInstrument,
						dbInstrMap map[string]bool) ([]*jobmanager.ScheduledJob, error) {
	var jobs []*jobmanager.ScheduledJob

	for _, di := range instruments {
		toAdd := true

		if dbInstrMap != nil {
			_, ok := dbInstrMap[di.Symbol]
			toAdd = !ok
		}

		if toAdd {
			sj,err := addDataInstrument(tx, dp, di)
			if err != nil {
				return nil, err
			}

			if sj != nil {
				jobs = append(jobs, sj)
			}
		}
	}

	return jobs, nil
}

//=============================================================================

func addDataInstrument(tx *gorm.DB, dp *db.DataProduct, di *db.DataInstrument) (*jobmanager.ScheduledJob, error) {
	var isNew bool
	var block *db.DataBlock
	var err   error

	if shouldLoad(di, dp.Months) {
		block, isNew, err = getOrCreateDataBlock(tx, dp, di)
		if err != nil {
			return nil, err
		}
	}

	err = db.AddDataInstrument(tx, di)
	if err != nil {
		return nil, err
	}

	if isNew {
		var sj *jobmanager.ScheduledJob
		sj, err = addDownloadJob(tx, block, di, dp)
		if err != nil {
			return nil, err
		}

		return sj, nil
	}

	return nil, nil
}

//=============================================================================

func shouldLoad(di *db.DataInstrument, months string) bool {
	if di.Continuous || len(di.Month) == 0 {
		return false
	}

	return strings.Index(months, di.Month) != -1
}

//=============================================================================

func getOrCreateDataBlock(tx *gorm.DB, dp *db.DataProduct, di *db.DataInstrument) (*db.DataBlock, bool, error) {
	block := jobmanager.GetDataBlock(dp.SystemCode, dp.Symbol, di.Symbol)
	isNew := false

	if block == nil {
		block = &db.DataBlock{
			SystemCode: dp.SystemCode,
			Root:       dp.Symbol,
			Symbol:     di.Symbol,
			Global:     true,
			Status:     db.DBStatusWaiting,
		}

		err := db.AddDataBlock(tx, block)
		if err != nil {
			return nil, false, err
		}

		isNew = true
	}

	di.DataBlockId = &block.Id

	return block, isNew, nil
}

//=============================================================================

func addDownloadJob(tx *gorm.DB, block *db.DataBlock, di *db.DataInstrument, dp *db.DataProduct) (*jobmanager.ScheduledJob, error) {
	job := CreateDownloadJob(di, block, 0, dp)
	err := db.AddDownloadJob(tx, job)
	if err != nil {
		return nil, err
	}

	return jobmanager.NewScheduledJob(dp.Username, block, job), nil
}

//=============================================================================

func calcLoadFrom(expDate *time.Time) types.Date {
	//--- For every instrument, we consider 1 year of data
	old := expDate.Add(-DaysBack * 24 * time.Hour)
	return types.ToDate(&old)
}

//=============================================================================

func calcLoadTo(expDate *time.Time) types.Date {
	date := expDate.UTC()
	return types.ToDate(&date)
}

//=============================================================================

func sendRollRecalcMessage(tx *gorm.DB, id uint) error {
	job := &rollover.RecalcJob{
		DataProductId: id,
	}

	err := msg.SendMessage(msg.ExCollector, msg.SourceRollRecalcJob, msg.TypeCreate, job, tx)

	if err != nil {
		slog.Error("sendRollRecalcJobMessage: Could not publish the upload message", "error", err.Error())
	}

	return err
}

//=============================================================================

func addVirtualInstrument(tx *gorm.DB, dp *db.DataProduct) error {
	di := &db.DataInstrument{
		DataProductId    : dp.Id,
		Symbol           : "#" + dp.Symbol,
		Name             : dp.Symbol + " [Virtual instrument]",
		Continuous       : true,
		VirtualInstrument: true,
		RolloverStatus   : db.DIRollStatusWaiting,
	}

	return db.AddDataInstrument(tx, di)
}

//=============================================================================
