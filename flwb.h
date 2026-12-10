// free list with blocks

#pragma once

#include <cstdint>
#include <new>
#include <bit>
#include <type_traits>

struct flwb_settings_t{
  uintptr_t block_total_divisor = 16;
  bool implement_safe_consume = true;
  bool implement_rotate = false;
};
template<
  typename data_t,
  uintptr_t t_max_threads,
  uintptr_t t_data_amount,
  flwb_settings_t t_flwb_settings = {}
>
struct flwb_t{
  static constexpr auto data_per_block = []{
    constexpr auto n =
      (t_data_amount - 1) /
      (t_max_threads * t_flwb_settings.block_total_divisor) + 1;

    constexpr auto lower = std::bit_floor(n);

    return n - lower > lower / 2 ? lower * 2 : lower;
  }();

  static constexpr auto data_amount = (
    (t_data_amount - 1) / data_per_block +
    (2 + t_flwb_settings.implement_safe_consume) * t_max_threads - 1 - t_flwb_settings.implement_safe_consume +
    t_flwb_settings.implement_rotate
  ) * data_per_block;

  static constexpr auto block_count = data_amount / data_per_block + t_max_threads * 2 - 1;

  static auto elem_count(auto& a){
    return sizeof(a) / sizeof(a[0]);
  }
  static auto& at_wrap(auto& a, auto& v){
    return a[v % elem_count(a)];
  }

  struct thread_data_default_t{
    uint32_t *current_block_ptr;
    uint32_t *block_index_ptrs[2];
    uint32_t *block_size_ptr;
  };
  struct thread_data_rotate_t{
    uint32_t *block_index_ptrs[2];
    uint32_t *block_size_ptrs[2];
  };
  struct alignas(std::hardware_destructive_interference_size) thread_data_t :
    std::conditional_t<t_flwb_settings.implement_rotate, thread_data_rotate_t, thread_data_default_t>{};

  thread_data_t thread_data[t_max_threads];

  static constexpr auto invalid = (uint32_t)-1;
  static_assert(data_amount < invalid);

  template <typename T, uintptr_t t_size>
  struct ring_mpmc_t{
    static constexpr auto size = t_size;

    alignas(std::hardware_destructive_interference_size) uint64_t producer;
    alignas(std::hardware_destructive_interference_size) uint64_t consumer = 0;

    struct cold_data_t{
      T data[size];
    };

    void produce_unsafe(cold_data_t& cold_data, const T& elem){
      auto p = __atomic_fetch_add(&producer, 1, __ATOMIC_SEQ_CST);

      while(1){
        T expected = invalid;
        if(
          __builtin_expect(
            __atomic_compare_exchange_n(
              &at_wrap(cold_data.data, p),
              &expected,
              elem,
              0,
              __ATOMIC_SEQ_CST,
              __ATOMIC_SEQ_CST
            ),
            true
          )
        ){
          break;
        }
        // its almost impossible to come here. so no relax needed.
      }
    }
    T consume_unsafe(cold_data_t& cold_data){
      auto c = __atomic_fetch_add(&consumer, 1, __ATOMIC_SEQ_CST);

      while(1){
        auto d = __atomic_exchange_n(&at_wrap(cold_data.data, c), invalid, __ATOMIC_SEQ_CST);
        if(__builtin_expect(d != invalid, true)){
          return d;
        }
        // its almost impossible to come here. so no relax needed.
      }
    }
  };

  ring_mpmc_t<uint32_t, data_amount / data_per_block> ring_full;
  ring_mpmc_t<uint32_t, block_count - t_max_threads> ring_free;

  decltype(ring_full)::cold_data_t ring_full_cold_data;
  decltype(ring_free)::cold_data_t ring_free_cold_data;

  uint32_t blocks[block_count][data_per_block];

  private:
  template<bool unsafe>
  uint32_t _consume(uintptr_t thread_index){
    auto& td = thread_data[thread_index];
    if constexpr(t_flwb_settings.implement_rotate){
      if(td.block_size_ptrs[0] == td.block_index_ptrs[0]){
        if constexpr(t_flwb_settings.implement_safe_consume && !unsafe){
          auto p = __atomic_load_n(&ring_full.producer, __ATOMIC_SEQ_CST);
          auto c = __atomic_load_n(&ring_full.consumer, __ATOMIC_SEQ_CST);
          if((int64_t)(p - c) < (int64_t)t_max_threads){
            return invalid;
          }
        }
        ring_free.produce_unsafe(ring_free_cold_data, uintptr_t(td.block_index_ptrs[0] - *blocks) / data_per_block);
        td.block_index_ptrs[0] = blocks[ring_full.consume_unsafe(ring_full_cold_data)];
        td.block_size_ptrs[0] = td.block_index_ptrs[0] + data_per_block;
      }

      td.block_size_ptrs[0] -= 1;

      return *td.block_size_ptrs[0];
    }
    else{
      if(td.block_size_ptr - td.current_block_ptr == 0) do{
        if(td.current_block_ptr != td.block_index_ptrs[0]){
          td.current_block_ptr = td.block_index_ptrs[0];
          td.block_size_ptr = td.current_block_ptr + data_per_block;
          break;
        }
        if constexpr(t_flwb_settings.implement_safe_consume && !unsafe){
          auto p = __atomic_load_n(&ring_full.producer, __ATOMIC_SEQ_CST);
          auto c = __atomic_load_n(&ring_full.consumer, __ATOMIC_SEQ_CST);
          if((int64_t)(p - c) < (int64_t)t_max_threads){
            return invalid;
          }
        }
        ring_free.produce_unsafe(ring_free_cold_data, uintptr_t(td.block_index_ptrs[0] - *blocks) / data_per_block);
        td.block_index_ptrs[0] = blocks[ring_full.consume_unsafe(ring_full_cold_data)];
        td.current_block_ptr = td.block_index_ptrs[0];
        td.block_size_ptr = td.current_block_ptr + data_per_block;
      }while(0);

      td.block_size_ptr -= 1;

      return *td.block_size_ptr;
    }
  }
  public:

  uint32_t consume(uintptr_t thread_index){
    return _consume<false>(thread_index);
  }

  // this function always does unsafe consume doesn't matter what flwb settings you have.
  // you can use it whenever you are sure that total consume* did not exceed t_data_amount.
  uint32_t consume_unsafe(uintptr_t thread_index){
    return _consume<true>(thread_index);
  }

  void produce(uintptr_t thread_index, uint32_t data_index){
    auto& td = thread_data[thread_index];

    if constexpr(t_flwb_settings.implement_rotate){
      if(td.block_size_ptrs[1] - td.block_index_ptrs[1] == data_per_block){
        ring_full.produce_unsafe(ring_full_cold_data, uintptr_t(td.block_index_ptrs[1] - *blocks) / data_per_block);
        td.block_index_ptrs[1] = blocks[ring_free.consume_unsafe(ring_free_cold_data)];
        td.block_size_ptrs[1] = td.block_index_ptrs[1];
      }
      *td.block_size_ptrs[1] = data_index;
      td.block_size_ptrs[1] += 1;
    }
    else{
      if(td.block_size_ptr - td.current_block_ptr == data_per_block) do{
        if(td.current_block_ptr == td.block_index_ptrs[0]){
          td.current_block_ptr = td.block_index_ptrs[1];
          td.block_size_ptr = td.current_block_ptr;
          break;
        }
        ring_full.produce_unsafe(ring_full_cold_data, uintptr_t(td.block_index_ptrs[1] - *blocks) / data_per_block);
        td.block_index_ptrs[1] = blocks[ring_free.consume_unsafe(ring_free_cold_data)];
        td.current_block_ptr = td.block_index_ptrs[1];
        td.block_size_ptr = td.current_block_ptr;
      }while(0);

      *td.block_size_ptr = data_index;

      td.block_size_ptr += 1;
    }
  }

  // this function takes your recently used data_index and return old data_index that not used for long time.
  // it's like produces your data_index and consumes some other data_index that's better to use.
  // it can be useful in RCU-like (not RCU of course) systems where you dont want to recycle data too fast.
  // rotate can give itself when it is not motivated enough.
  uint32_t rotate(uintptr_t thread_index, uint32_t data_index) requires (t_flwb_settings.implement_rotate) {
    auto& td = thread_data[thread_index];

    if(td.block_size_ptrs[0] == td.block_index_ptrs[0]){
      auto p = __atomic_load_n(&ring_full.producer, __ATOMIC_SEQ_CST);
      auto c = __atomic_load_n(&ring_full.consumer, __ATOMIC_SEQ_CST);

      if((int64_t)(p - c) < (int64_t)t_max_threads){
        return data_index;
      }

      ring_free.produce_unsafe(ring_free_cold_data, uintptr_t(td.block_index_ptrs[0] - *blocks) / data_per_block);
      td.block_index_ptrs[0] = blocks[ring_full.consume_unsafe(ring_full_cold_data)];
      td.block_size_ptrs[0] = td.block_index_ptrs[0] + data_per_block;
    }

    produce(thread_index, data_index);

    td.block_size_ptrs[0] -= 1;
    return *td.block_size_ptrs[0];
  }

  flwb_t(){
    ring_full.producer = decltype(ring_full)::size;
    for(auto i = ring_full.producer; i--;){
      ring_full_cold_data.data[i] = i;
      for(auto bi = data_per_block; bi--;){
        blocks[i][bi] = i * data_per_block + bi;
      }
    }

    ring_free.producer = elem_count(blocks) - decltype(ring_full)::size;
    for(auto i = ring_free.producer; i--;){
      ring_free_cold_data.data[i] = decltype(ring_full)::size + i;
    }
    for(auto i = decltype(ring_free)::size - ring_free.producer; i--;){
      ring_free_cold_data.data[ring_free.producer + i] = invalid;
    }

    for(auto i = t_max_threads; i--;){
      thread_data[i].block_index_ptrs[0] = blocks[ring_full.consume_unsafe(ring_full_cold_data)];
      thread_data[i].block_index_ptrs[1] = blocks[ring_free.consume_unsafe(ring_free_cold_data)];

      if constexpr(t_flwb_settings.implement_rotate){
        thread_data[i].block_size_ptrs[0] = thread_data[i].block_index_ptrs[0] + data_per_block;
        thread_data[i].block_size_ptrs[1] = thread_data[i].block_index_ptrs[1];
      }
      else{
        thread_data[i].current_block_ptr = thread_data[i].block_index_ptrs[0];
        thread_data[i].block_size_ptr = thread_data[i].current_block_ptr + data_per_block;
      }
    }
  }

  data_t datas[data_amount];
};
