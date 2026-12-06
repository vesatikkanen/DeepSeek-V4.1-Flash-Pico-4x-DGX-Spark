// The sampler's Gumbel(0,1) noise: one definition, shared by every caller that must agree on it.
//
//   * model/sample.cu        k_sample's Gumbel-max (the token the client receives)
//   * dspark/dspark.cu       the draft module's coupled noise (a draft must see the verifier's noise)
//   * model/model.cu         the certified head's pruning bound (DSGB10_CERT=2)
//
// The certified head's Cauchy-Schwarz bound is only sound if it prunes with the same noise the
// sampler draws, so these three must never diverge. Keeping the definition here, in a header with no
// CUDA dependency, also lets the host-only regression test (tests/sample_rng_test.cpp) compile it
// without a GPU.
//
// Gumbel-max needs an OPEN unit interval. The 24-bit midpoint form this replaced rounded its largest
// bin to 1 in float32 (16777215 + 0.5 is a tie rounded up); log(-log(1)) is then -infinity, and an
// arbitrary vocabulary token wins regardless of its logit. unit_f32 uses 23 bits, which is exact in
// float32 and never reaches 1.0f.
#pragma once
#include <cmath>
#include <cstdint>

#ifdef __CUDACC__
#define DS_RNG_HD __host__ __device__ __forceinline__
#else
#define DS_RNG_HD inline
#endif

namespace model::ops {

// SplitMix64's finaliser: the hash every caller mixes its (seed, position, id) through.
DS_RNG_HD uint64_t mix64(uint64_t x) {
  x ^= x >> 31;
  x *= 0xBF58476D1CE4E5B9ull;
  x ^= x >> 29;
  x *= 0x94D049BB133111EBull;
  x ^= x >> 32;
  return x;
}

// Strict open (0, 1) uniform in IEEE-754 float32. 23 bits is the most a float32 mantissa holds
// exactly, so 8388607.0f + 0.5f never rounds up to 1.0f.
DS_RNG_HD float unit_f32(uint64_t h) { return ((float)(h >> 41) + 0.5f) * (1.0f / 8388608.0f); }

// Exact finite Gumbel(0,1) noise: -log(-log1p(-v)) with 32-bit upper-tail resolution. Never +inf,
// -inf or NaN for any hash.
DS_RNG_HD float gumbel_noise(uint64_t h) {
  const float v = fminf(((float)(h >> 32) + 0.5f) * (1.0f / 4294967296.0f), 0.99999994f);
  return -logf(-log1pf(-v));
}

}  // namespace model::ops

#undef DS_RNG_HD
