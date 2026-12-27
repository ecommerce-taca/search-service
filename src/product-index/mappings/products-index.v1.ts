import {
  IndicesIndexSettings,
  MappingTypeMapping,
} from '@elastic/elasticsearch/lib/api/types';

export const PRODUCTS_INDEX_SETTINGS_V1: IndicesIndexSettings = {
  index: {
    refresh_interval: '1s',
  },
  analysis: {
    char_filter: {
      vi_d_normalize: {
        type: 'mapping',
        mappings: ['đ => d', 'Đ => D'],
      },
    },
    analyzer: {
      vi_baseline: {
        type: 'custom',
        char_filter: ['vi_d_normalize'],
        tokenizer: 'standard',
        filter: ['lowercase', 'vi_asciifolding'],
      },
      vi_text: {
        type: 'custom',
        char_filter: ['vi_d_normalize'],
        tokenizer: 'standard',
        filter: [
          'vi_word_delimiter',
          'flatten_graph',
          'lowercase',
          'vi_asciifolding',
        ],
      },
      vi_edge_ngram: {
        type: 'custom',
        char_filter: ['vi_d_normalize'],
        tokenizer: 'standard',
        filter: [
          'vi_word_delimiter',
          'flatten_graph',
          'lowercase',
          'vi_asciifolding',
          'vi_edge_ngram_filter',
        ],
      },
    },
    filter: {
      vi_asciifolding: {
        type: 'asciifolding',
        preserve_original: true,
      },
      vi_word_delimiter: {
        type: 'word_delimiter_graph',
        split_on_numerics: true,
        split_on_case_change: false,
        generate_word_parts: true,
        generate_number_parts: true,
        preserve_original: true,
      },
      vi_edge_ngram_filter: {
        type: 'edge_ngram',
        min_gram: 2,
        max_gram: 20,
      },
    },
  },
};

export const PRODUCTS_INDEX_MAPPING_V1: MappingTypeMapping = {
  dynamic: 'strict',
  properties: {
    product_id: { type: 'keyword' },
    shop_id: { type: 'keyword' },
    slug: { type: 'keyword' },
    category_ids: { type: 'keyword' },
    category_path: {
      type: 'keyword',
      fields: {
        text: {
          type: 'text',
          analyzer: 'vi_text',
          search_analyzer: 'vi_baseline',
        },
        prefix: {
          type: 'text',
          analyzer: 'vi_edge_ngram',
          search_analyzer: 'vi_baseline',
        },
      },
    },
    brand: {
      type: 'keyword',
      fields: {
        text: {
          type: 'text',
          analyzer: 'vi_text',
          search_analyzer: 'vi_baseline',
        },
        prefix: {
          type: 'text',
          analyzer: 'vi_edge_ngram',
          search_analyzer: 'vi_baseline',
        },
      },
    },
    currency: { type: 'keyword' },
    visibility_status: { type: 'keyword' },
    source_event_id: { type: 'keyword' },
    title: {
      type: 'text',
      analyzer: 'vi_text',
      search_analyzer: 'vi_baseline',
      fields: {
        prefix: {
          type: 'text',
          analyzer: 'vi_edge_ngram',
          search_analyzer: 'vi_baseline',
        },
      },
    },
    title_exact: { type: 'keyword' },
    description: { type: 'text' },
    price: { type: 'long' },
    rating_avg: { type: 'double' },
    rating_count: { type: 'integer' },
    sales_count: { type: 'long' },
    attributes: { type: 'flattened' },
    spec_attributes: { type: 'flattened' },
    attribute_pairs: { type: 'keyword' },
    variant_skus: { type: 'object', enabled: false },
    suggest: {
      type: 'completion',
      analyzer: 'vi_baseline',
    },
    source_version: { type: 'long' },
    indexed_at: { type: 'date' },
    created_at: { type: 'date' },
    cover_url: { type: 'keyword', index: false },
    shop: {
      properties: {
        shop_id: { type: 'keyword' },
        name: {
          type: 'text',
          fields: {
            keyword: { type: 'keyword' },
          },
        },
      },
    },
  },
};
