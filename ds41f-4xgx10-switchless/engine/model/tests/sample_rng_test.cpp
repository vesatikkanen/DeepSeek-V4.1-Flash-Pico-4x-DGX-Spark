// No GPU/model required. Exercise the exact helper the sampler, the draft module and the certified
// head use, not a reimplementation of the fix.
// Build: c++ -std=c++20 -O3 -Iengine this.cpp
#include "model/gumbel_rng.h"

#include <cmath>
#include <cstdio>
#include <cstdlib>

static void check(bool ok, const char* what) {
  if (!ok) {
    std::fprintf(stderr, "FAIL: %s\n", what);
    std::exit(1);
  }
}

// The 24-bit midpoint form the fix replaced: its largest bin rounds to 1.0f in float32.
static float legacy_unit(uint64_t h) { return ((float)(h >> 40) + 0.5f) * (1.0f / 16777216.0f); }
static float legacy_gumbel(uint64_t h) {
  const float u = legacy_unit(h);
  return u >= 1.0f ? INFINITY : -std::log(-std::log(u));
}

int main() {
  // 1. unit_f32 is strictly inside (0, 1) for every 23-bit bin, and the lower hash bits never change
  //    it. The legacy form has exactly one closed bin in its own 24-bit space.
  int bad = 0;
  for (uint64_t bin = 0; bin < (1u << 23); ++bin) {
    const uint64_t h = bin << 41;
    const float u = model::ops::unit_f32(h);
    bad += !(u > 0.f && u < 1.f);
    bad += u != model::ops::unit_f32(h | ((1ull << 41) - 1));
  }
  check(bad == 0, "unit_f32 must be open and independent of the lower hash bits");

  int legacy_closed = 0;
  for (uint64_t bin = 0; bin < (1u << 24); ++bin) {
    const float u = legacy_unit(bin << 40);
    legacy_closed += !(u > 0.f && u < 1.f);
  }
  check(legacy_closed == 1, "the legacy form must reproduce exactly one closed bin");

  // 2. The Gumbel noise is finite for every hash, including the adversarial endpoints.
  const uint64_t adversarial[] = {0ull, 1ull, ~0ull, 0xffffff0000000000ull, 0x000000ffffffffffull};
  for (uint64_t h : adversarial) {
    check(std::isfinite(model::ops::gumbel_noise(h)), "gumbel_noise must be finite");
  }
  check(std::isinf(legacy_gumbel(0xffffff0000000000ull)), "the legacy form must reproduce +inf");

  // 3. A tail token can no longer win on noise alone: the legacy form lets a -1000 logit beat a 10
  //    logit, the fixed form does not.
  const uint64_t h = 0xffffff0000000000ull;
  const float unlikely = -1000.f, likely = 10.f;
  check(unlikely + legacy_gumbel(h) > likely, "legacy tail token must win regardless of its logit");
  check(unlikely + model::ops::gumbel_noise(h) < likely, "fixed tail token must not force a win");

  // 4. The full vocabulary is finite for a fixed seed: the sampler can never draw a non-finite score.
  const uint64_t seed = 129;
  int nonfinite = 0;
  for (int id = 0; id < 129280; ++id) {
    const uint64_t r = model::ops::mix64(model::ops::mix64(seed) + (uint64_t)id * 0xD1B54A32D192ED03ull);
    nonfinite += !std::isfinite(model::ops::gumbel_noise(r));
  }
  check(nonfinite == 0, "the full vocabulary's Gumbel noise must be finite");

  std::printf(
      "PASS: 2^23 bins open and lower-bit invariant; exactly 1 legacy closed bin; legacy +inf and "
      "impossible-token win reproduced and rejected; full vocabulary finite\n");
  return 0;
}
