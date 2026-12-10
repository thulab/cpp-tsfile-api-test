// Test helper for the rc/2.5.1 TableQueryExecutor API.
//
// The 2.5.0-era convenience entry point
//   TableQueryExecutor(table, columns, filters...)
// was replaced by the schema + meta-index-root overload. This shim resolves
// the table schema and root node for tests that only know the table name, and
// keeps the 2.5.0 batch/row switch semantics (batch_size <= 0 = row mode).
#ifndef PROBE_COMPAT_H
#define PROBE_COMPAT_H

#include <memory>
#include <string>
#include <vector>

#include "common/schema.h"
#include "common/tsfile_common.h"
#include "file/local_random_access_read_file.h"
#include "file/random_access_read_file.h"
#include "file/tsfile_io_reader.h"
#include "reader/expression.h"
#include "reader/filter/field_filter.h"
#include "reader/filter/tag_filter.h"
#include "reader/meta_data_querier.h"
#include "reader/result_set.h"
#include "reader/table_query_executor.h"

namespace probecompat {

class TableQueryExecutorCompat {
   public:
    TableQueryExecutorCompat(storage::RandomAccessReadFile* f, int block_size) {
        io_ = new storage::TsFileIOReader();
        io_->init(f);
        mq_ = new storage::MetadataQuerier(io_);
        // Old callers pass the batch size here: <= 0 meant row mode, > 0
        // meant block mode. The new four-argument constructor's block size
        // must stay positive; the batch mode is selected per query below.
        mode_batch_ = block_size > 0 ? block_size : 0;
        ex_ = new storage::TableQueryExecutor(
            mq_, io_, storage::TableQueryExecutor::TableQueryOrdering::DEVICE,
            block_size > 0 ? block_size : 1024);
    }
    ~TableQueryExecutorCompat() {
        // TableQueryExecutor owns and deletes both mq_ and io_.
        delete ex_;
    }
    int query(const std::string& table_name,
              const std::vector<std::string>& cols,
              storage::Filter* time_filter, storage::Expression* tag_filter,
              storage::Expression* field_filter, int offset, int limit,
              storage::ResultSet*& rs) {
        storage::TsFileMeta* meta = nullptr;
        int ret = ex_->get_whole_file_metadata(meta);
        if (ret != common::E_OK) {
            return ret;
        }
        if (meta == nullptr) {
            return common::E_TSFILE_CORRUPTED;
        }
        std::shared_ptr<storage::TableSchema> schema;
        ret = meta->get_table_schema(table_name, schema);
        if (ret != common::E_OK) {
            return ret;
        }
        storage::MetaIndexNode* root = nullptr;
        ret = meta->get_table_metaindex_node(table_name, root);
        if (ret != common::E_OK) {
            return ret;
        }
        storage::TagFilter::Ptr bound_tag;
        if (tag_filter) {
            int b = storage::TagFilter::bind(*tag_filter, *schema, bound_tag);
            if (b != common::E_OK) return b;
        }
        storage::FieldFilter::Ptr bound_field;
        if (field_filter) {
            int b =
                storage::FieldFilter::bind(*field_filter, *schema, bound_field);
            if (b != common::E_OK) return b;
        }
        storage::TimeFilter::Ptr tf(time_filter);
        return ex_->query(schema, root, cols, std::move(tf), offset, limit, rs,
                          std::move(bound_tag), std::move(bound_field),
                          mode_batch_);
    }
    void destroy_query_data_set(storage::ResultSet* rs) {
        ex_->destroy_query_data_set(rs);
    }

   private:
    storage::TsFileIOReader* io_ = nullptr;
    storage::MetadataQuerier* mq_ = nullptr;
    storage::TableQueryExecutor* ex_ = nullptr;
    int mode_batch_ = 0;
};

}  // namespace probecompat

#endif  // PROBE_COMPAT_H
