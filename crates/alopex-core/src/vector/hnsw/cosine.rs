//! Cosine scoring with the HNSW four-lane f64 accumulation order.

#[cfg(target_arch = "x86_64")]
type ScoreFn = unsafe fn(&[f32], &[f32], f64, f64) -> f64;
#[cfg(target_arch = "x86_64")]
type Score4Fn = unsafe fn(&[f32], [&[f32]; 4], f64, [f64; 4]) -> [f64; 4];
#[cfg(target_arch = "x86_64")]
type Score4Q64Fn = unsafe fn(&[f64], [&[f32]; 4], f64, [f64; 4]) -> [f64; 4];

/// Selected once per graph; the function pointer never escapes this module.
#[derive(Clone, Copy)]
pub(super) struct CosineKernel {
    #[cfg(target_arch = "x86_64")]
    score: ScoreFn,
    #[cfg(target_arch = "x86_64")]
    score4: Score4Fn,
    #[cfg(target_arch = "x86_64")]
    score4_q64: Score4Q64Fn,
}

impl CosineKernel {
    /// Picks the widest tier the CPU reports. Every tier performs the same f64
    /// operations in the same order, so the choice never changes a score bit:
    /// `avx+fma` (fused add; exact because an f32 x f32 product fits in f64),
    /// `avx` (separate multiply and add), then portable scalar code. Without the
    /// `fma` CPU flag the fused tier is never selected, so `mul_add` never falls
    /// back to a software routine on the hot path.
    pub(super) fn select() -> Self {
        #[cfg(target_arch = "x86_64")]
        {
            let avx_available = std::arch::is_x86_feature_detected!("avx");
            if avx_available && std::arch::is_x86_feature_detected!("fma") {
                return Self {
                    score: avx,
                    score4: avx_fma4,
                    score4_q64: avx_fma4_q64,
                };
            }
            if avx_available {
                return Self {
                    score: avx,
                    score4: avx4,
                    score4_q64: avx4_q64,
                };
            }
            Self {
                score: scalar,
                score4: scalar4_unsafe,
                score4_q64: scalar4_q64_unfused_unsafe,
            }
        }
        #[cfg(not(target_arch = "x86_64"))]
        Self {}
    }

    /// Same scores as `score4`, with the query already widened to f64 once per search.
    #[inline]
    pub(super) fn score4_q64(
        self,
        left: &[f64],
        rights: [&[f32]; 4],
        ln: f64,
        rns: [f64; 4],
    ) -> [f64; 4] {
        // SAFETY: as for `score`; select verifies the target features.
        #[cfg(target_arch = "x86_64")]
        unsafe {
            (self.score4_q64)(left, rights, ln, rns)
        }
        #[cfg(not(target_arch = "x86_64"))]
        scalar4_q64(left, rights, ln, rns)
    }

    #[inline]
    pub(super) fn score(self, left: &[f32], right: &[f32], ln: f64, rn: f64) -> f64 {
        // SAFETY: select is the only constructor and verifies the target feature
        // before storing avx. Both implementations accept arbitrary slice lengths.
        #[cfg(target_arch = "x86_64")]
        unsafe {
            (self.score)(left, right, ln, rn)
        }
        #[cfg(not(target_arch = "x86_64"))]
        scalar(left, right, ln, rn)
    }

    /// Scores four vectors against one query. Each result is bit-identical to
    /// `score` for that vector; the four reductions are interleaved so their
    /// dependent additions overlap instead of waiting on each other.
    #[inline]
    pub(super) fn score4(
        self,
        left: &[f32],
        rights: [&[f32]; 4],
        ln: f64,
        rns: [f64; 4],
    ) -> [f64; 4] {
        // SAFETY: as for `score`; select verifies the target feature.
        #[cfg(target_arch = "x86_64")]
        unsafe {
            (self.score4)(left, rights, ln, rns)
        }
        #[cfg(not(target_arch = "x86_64"))]
        scalar4(left, rights, ln, rns)
    }
}

#[cfg(target_arch = "x86_64")]
unsafe fn scalar4_unsafe(left: &[f32], rights: [&[f32]; 4], ln: f64, rns: [f64; 4]) -> [f64; 4] {
    scalar4(left, rights, ln, rns)
}

pub(super) fn scalar4(left: &[f32], rights: [&[f32]; 4], ln: f64, rns: [f64; 4]) -> [f64; 4] {
    let length = left.len();
    if rights.iter().any(|right| right.len() != length) {
        return std::array::from_fn(|v| scalar(left, rights[v], ln, rns[v]));
    }
    let (left_chunks, left_remainder) = left.as_chunks::<4>();
    let right_parts: [(&[[f32; 4]], &[f32]); 4] =
        std::array::from_fn(|v| rights[v].as_chunks::<4>());
    let mut dots = [[0.0f64; 4]; 4];
    for (index, left) in left_chunks.iter().enumerate() {
        for v in 0..4 {
            let right = &right_parts[v].0[index];
            for lane in 0..4 {
                dots[v][lane] += f64::from(left[lane]) * f64::from(right[lane]);
            }
        }
    }
    std::array::from_fn(|v| {
        if ln == 0.0 || rns[v] == 0.0 {
            return 0.0;
        }
        let mut dot = dots[v][0] + dots[v][1] + dots[v][2] + dots[v][3];
        for (&a, &b) in left_remainder.iter().zip(right_parts[v].1) {
            dot += f64::from(a) * f64::from(b);
        }
        (dot / (ln * rns[v])).clamp(-1.0, 1.0)
    })
}

/// Same scores as `scalar4`, with the query converted to f64 once per search.
/// The conversion is exact, so every product and sum is the same f64 operation.
#[cfg_attr(target_arch = "x86_64", allow(dead_code))]
pub(super) fn scalar4_q64(left: &[f64], rights: [&[f32]; 4], ln: f64, rns: [f64; 4]) -> [f64; 4] {
    // Fused adds are hardware instructions on aarch64 only; elsewhere `mul_add`
    // may be a software routine, so those targets keep the separate operations.
    scalar4_q64_with(left, rights, ln, rns, cfg!(target_arch = "aarch64"))
}

#[cfg(target_arch = "x86_64")]
unsafe fn scalar4_q64_unfused_unsafe(
    left: &[f64],
    rights: [&[f32]; 4],
    ln: f64,
    rns: [f64; 4],
) -> [f64; 4] {
    scalar4_q64_with(left, rights, ln, rns, false)
}

pub(super) fn scalar4_q64_with(
    left: &[f64],
    rights: [&[f32]; 4],
    ln: f64,
    rns: [f64; 4],
    fma: bool,
) -> [f64; 4] {
    let length = left.len();
    if rights.iter().any(|right| right.len() != length) {
        return std::array::from_fn(|v| {
            let narrow: Vec<f32> = left.iter().map(|&x| x as f32).collect();
            scalar(&narrow, rights[v], ln, rns[v])
        });
    }
    let (left_chunks, left_remainder) = left.as_chunks::<4>();
    let right_parts: [(&[[f32; 4]], &[f32]); 4] =
        std::array::from_fn(|v| rights[v].as_chunks::<4>());
    let mut dots = [[0.0f64; 4]; 4];
    if fma {
        for (index, left) in left_chunks.iter().enumerate() {
            for v in 0..4 {
                let right = &right_parts[v].0[index];
                for lane in 0..4 {
                    // The f32 x f32 product is exact in f64, so fusing the add is bit-identical.
                    dots[v][lane] = left[lane].mul_add(f64::from(right[lane]), dots[v][lane]);
                }
            }
        }
    } else {
        for (index, left) in left_chunks.iter().enumerate() {
            for v in 0..4 {
                let right = &right_parts[v].0[index];
                for lane in 0..4 {
                    dots[v][lane] += left[lane] * f64::from(right[lane]);
                }
            }
        }
    }
    std::array::from_fn(|v| {
        if rns[v] == 0.0 || ln == 0.0 {
            return 0.0;
        }
        let mut dot = dots[v][0] + dots[v][1] + dots[v][2] + dots[v][3];
        for (&a, &b) in left_remainder.iter().zip(right_parts[v].1) {
            dot += a * f64::from(b);
        }
        (dot / (ln * rns[v])).clamp(-1.0, 1.0)
    })
}

/// Requires AVX; the four reductions are independent accumulators.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
unsafe fn avx4(left: &[f32], rights: [&[f32]; 4], ln: f64, rns: [f64; 4]) -> [f64; 4] {
    use std::arch::x86_64::*;
    let length = left.len();
    if rights.iter().any(|right| right.len() != length) {
        return std::array::from_fn(|v| unsafe { avx(left, rights[v], ln, rns[v]) });
    }
    let (left_chunks, left_remainder) = left.as_chunks::<4>();
    let right_parts: [(&[[f32; 4]], &[f32]); 4] =
        std::array::from_fn(|v| rights[v].as_chunks::<4>());
    let mut lanes = [_mm256_setzero_pd(); 4];
    for (index, left) in left_chunks.iter().enumerate() {
        // SAFETY: each array has four initialized f32 values; loadu needs no alignment.
        let left = unsafe { _mm256_cvtps_pd(_mm_loadu_ps(left.as_ptr())) };
        for v in 0..4 {
            let right = unsafe { _mm256_cvtps_pd(_mm_loadu_ps(right_parts[v].0[index].as_ptr())) };
            lanes[v] = _mm256_add_pd(lanes[v], _mm256_mul_pd(left, right));
        }
    }
    std::array::from_fn(|v| {
        if ln == 0.0 || rns[v] == 0.0 {
            return 0.0;
        }
        let mut sums = [0.0; 4];
        // SAFETY: sums has room for all four f64 lanes.
        unsafe { _mm256_storeu_pd(sums.as_mut_ptr(), lanes[v]) };
        let mut dot = sums[0] + sums[1] + sums[2] + sums[3];
        for (&a, &b) in left_remainder.iter().zip(right_parts[v].1) {
            dot += f64::from(a) * f64::from(b);
        }
        (dot / (ln * rns[v])).clamp(-1.0, 1.0)
    })
}

/// Reduces four accumulators the way `scalar4` does (lanes added left to right,
/// then the tail), so the x86 tiers differ from it only in how products are summed.
#[cfg(target_arch = "x86_64")]
#[inline]
fn finish4(
    lanes: [std::arch::x86_64::__m256d; 4],
    add_tail: impl Fn(usize, f64) -> f64,
    ln: f64,
    rns: [f64; 4],
) -> [f64; 4] {
    use std::arch::x86_64::*;
    std::array::from_fn(|v| {
        if ln == 0.0 || rns[v] == 0.0 {
            return 0.0;
        }
        let mut sums = [0.0; 4];
        // SAFETY: sums has room for all four f64 lanes; storeu needs no alignment.
        unsafe { _mm256_storeu_pd(sums.as_mut_ptr(), lanes[v]) };
        let dot = add_tail(v, sums[0] + sums[1] + sums[2] + sums[3]);
        (dot / (ln * rns[v])).clamp(-1.0, 1.0)
    })
}

/// Requires AVX. The query is already f64; products and sums stay separate.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
unsafe fn avx4_q64(left: &[f64], rights: [&[f32]; 4], ln: f64, rns: [f64; 4]) -> [f64; 4] {
    use std::arch::x86_64::*;
    let length = left.len();
    if rights.iter().any(|right| right.len() != length) {
        return scalar4_q64_with(left, rights, ln, rns, false);
    }
    let (left_chunks, left_remainder) = left.as_chunks::<4>();
    let right_parts: [(&[[f32; 4]], &[f32]); 4] =
        std::array::from_fn(|v| rights[v].as_chunks::<4>());
    let mut lanes = [_mm256_setzero_pd(); 4];
    for (index, left) in left_chunks.iter().enumerate() {
        // SAFETY: each array has four initialized values; loadu needs no alignment.
        let left = unsafe { _mm256_loadu_pd(left.as_ptr()) };
        for v in 0..4 {
            let right = unsafe { _mm256_cvtps_pd(_mm_loadu_ps(right_parts[v].0[index].as_ptr())) };
            lanes[v] = _mm256_add_pd(lanes[v], _mm256_mul_pd(left, right));
        }
    }
    finish4(
        lanes,
        |v, mut dot| {
            for (&a, &b) in left_remainder.iter().zip(right_parts[v].1) {
                dot += a * f64::from(b);
            }
            dot
        },
        ln,
        rns,
    )
}

/// Requires AVX and FMA. A fused add of an f32 x f32 product is the same f64
/// result as a separate multiply and add, because the product is exact in f64.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
unsafe fn avx_fma4_q64(left: &[f64], rights: [&[f32]; 4], ln: f64, rns: [f64; 4]) -> [f64; 4] {
    use std::arch::x86_64::*;
    let length = left.len();
    if rights.iter().any(|right| right.len() != length) {
        return scalar4_q64_with(left, rights, ln, rns, false);
    }
    let (left_chunks, left_remainder) = left.as_chunks::<4>();
    let right_parts: [(&[[f32; 4]], &[f32]); 4] =
        std::array::from_fn(|v| rights[v].as_chunks::<4>());
    let mut lanes = [_mm256_setzero_pd(); 4];
    for (index, left) in left_chunks.iter().enumerate() {
        // SAFETY: each array has four initialized values; loadu needs no alignment.
        let left = unsafe { _mm256_loadu_pd(left.as_ptr()) };
        for v in 0..4 {
            let right = unsafe { _mm256_cvtps_pd(_mm_loadu_ps(right_parts[v].0[index].as_ptr())) };
            lanes[v] = _mm256_fmadd_pd(left, right, lanes[v]);
        }
    }
    finish4(
        lanes,
        |v, mut dot| {
            for (&a, &b) in left_remainder.iter().zip(right_parts[v].1) {
                dot += a * f64::from(b);
            }
            dot
        },
        ln,
        rns,
    )
}

/// Requires AVX and FMA; the query is still f32 (widened per chunk).
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
unsafe fn avx_fma4(left: &[f32], rights: [&[f32]; 4], ln: f64, rns: [f64; 4]) -> [f64; 4] {
    use std::arch::x86_64::*;
    let length = left.len();
    if rights.iter().any(|right| right.len() != length) {
        return std::array::from_fn(|v| unsafe { avx(left, rights[v], ln, rns[v]) });
    }
    let (left_chunks, left_remainder) = left.as_chunks::<4>();
    let right_parts: [(&[[f32; 4]], &[f32]); 4] =
        std::array::from_fn(|v| rights[v].as_chunks::<4>());
    let mut lanes = [_mm256_setzero_pd(); 4];
    for (index, left) in left_chunks.iter().enumerate() {
        // SAFETY: each array has four initialized f32 values; loadu needs no alignment.
        let left = unsafe { _mm256_cvtps_pd(_mm_loadu_ps(left.as_ptr())) };
        for v in 0..4 {
            let right = unsafe { _mm256_cvtps_pd(_mm_loadu_ps(right_parts[v].0[index].as_ptr())) };
            lanes[v] = _mm256_fmadd_pd(left, right, lanes[v]);
        }
    }
    finish4(
        lanes,
        |v, mut dot| {
            for (&a, &b) in left_remainder.iter().zip(right_parts[v].1) {
                dot += f64::from(a) * f64::from(b);
            }
            dot
        },
        ln,
        rns,
    )
}

pub(super) fn scalar(left: &[f32], right: &[f32], left_norm: f64, right_norm: f64) -> f64 {
    if left_norm == 0.0 || right_norm == 0.0 {
        return 0.0;
    }
    let length = left.len().min(right.len());
    let (left_chunks, left_remainder) = left[..length].as_chunks::<4>();
    let (right_chunks, right_remainder) = right[..length].as_chunks::<4>();
    let (mut dot0, mut dot1, mut dot2, mut dot3) = (0.0, 0.0, 0.0, 0.0);
    for (left, right) in left_chunks.iter().zip(right_chunks) {
        dot0 += f64::from(left[0]) * f64::from(right[0]);
        dot1 += f64::from(left[1]) * f64::from(right[1]);
        dot2 += f64::from(left[2]) * f64::from(right[2]);
        dot3 += f64::from(left[3]) * f64::from(right[3]);
    }
    let mut dot = dot0 + dot1 + dot2 + dot3;
    for (&a, &b) in left_remainder.iter().zip(right_remainder) {
        dot += f64::from(a) * f64::from(b);
    }
    (dot / (left_norm * right_norm)).clamp(-1.0, 1.0)
}

/// Requires AVX. Each load covers exactly one complete four-element chunk.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
unsafe fn avx(left: &[f32], right: &[f32], left_norm: f64, right_norm: f64) -> f64 {
    use std::arch::x86_64::*;
    if left_norm == 0.0 || right_norm == 0.0 {
        return 0.0;
    }
    let length = left.len().min(right.len());
    let (left_chunks, left_remainder) = left[..length].as_chunks::<4>();
    let (right_chunks, right_remainder) = right[..length].as_chunks::<4>();
    let mut lanes = _mm256_setzero_pd();
    for (left, right) in left_chunks.iter().zip(right_chunks) {
        // SAFETY: each array has four initialized f32 values. loadu does not
        // require alignment, and neither load extends beyond its array.
        let (left, right) = unsafe {
            (
                _mm256_cvtps_pd(_mm_loadu_ps(left.as_ptr())),
                _mm256_cvtps_pd(_mm_loadu_ps(right.as_ptr())),
            )
        };
        // Keep multiplication and addition separate: FMA would change rounding.
        lanes = _mm256_add_pd(lanes, _mm256_mul_pd(left, right));
    }
    let mut sums = [0.0; 4];
    // SAFETY: sums has room for all four f64 lanes; storeu needs no alignment.
    unsafe { _mm256_storeu_pd(sums.as_mut_ptr(), lanes) };
    let mut dot = sums[0] + sums[1] + sums[2] + sums[3];
    for (&a, &b) in left_remainder.iter().zip(right_remainder) {
        dot += f64::from(a) * f64::from(b);
    }
    (dot / (left_norm * right_norm)).clamp(-1.0, 1.0)
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn assert_matches(left: &[f32], right: &[f32], ln: f64, rn: f64) {
        let expected = scalar(left, right, ln, rn).to_bits();
        assert_eq!(
            CosineKernel::select().score(left, right, ln, rn).to_bits(),
            expected
        );
    }

    #[test]
    fn known_scores_preserve_reduction_order_tails_and_clamping() {
        #[cfg(target_arch = "x86_64")]
        {
            let available = std::arch::is_x86_feature_detected!("avx");
            let expected: unsafe fn(&[f32], &[f32], f64, f64) -> f64 =
                if available { avx } else { scalar };
            assert!(std::ptr::fn_addr_eq(CosineKernel::select().score, expected));
            eprintln!(
                "HNSW_COSINE_KERNEL={}",
                if available { "avx" } else { "scalar" }
            );
        }
        #[cfg(not(target_arch = "x86_64"))]
        eprintln!("HNSW_COSINE_KERNEL=scalar");
        let large = 2.0_f32.powi(60);
        type ScoreCase<'a> = (&'a [f32], &'a [f32], f64, f64, f64);
        let cases: &[ScoreCase<'_>] = &[
            (&[], &[], 1.0, 1.0, 0.0),
            (&[1.0], &[1.0], 0.0, 1.0, 0.0),
            (&[1.0], &[1.0], 1.0, 0.0, 0.0),
            (&[2.0], &[1.0], 1.0, 1.0, 1.0),
            (&[-2.0], &[1.0], 1.0, 1.0, -1.0),
            (&[large, 1.0, -large, 1.0], &[1.0; 4], 1.0, 2.0, 0.5),
            (
                &[
                    large, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, -large, 0.0, 0.0, 0.0, 1.0,
                ],
                &[1.0; 13],
                1.0,
                2.0,
                0.5,
            ),
        ];
        for &(a, b, an, bn, expected) in cases {
            assert_eq!(scalar(a, b, an, bn).to_bits(), expected.to_bits());
            assert_eq!(
                CosineKernel::select().score(a, b, an, bn).to_bits(),
                expected.to_bits()
            );
        }
        for length in 1..=7 {
            let a = &([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0][..length]);
            let b = [1.0; 8];
            let expected = (length * (length + 1) / 2) as f64 / 32.0;
            for (a, b) in [(a, b.as_slice()), (b.as_slice(), a)] {
                assert_eq!(scalar(a, b, 2.0, 16.0).to_bits(), expected.to_bits());
                assert_eq!(
                    CosineKernel::select().score(a, b, 2.0, 16.0).to_bits(),
                    expected.to_bits()
                );
            }
        }
    }

    #[test]
    fn tails_unaligned_slices_and_zero_norm_preserve_bits() {
        let values = [
            0.0,
            -0.0,
            f32::MIN_POSITIVE,
            f32::from_bits(1),
            f32::MAX,
            -f32::MAX,
            1.0,
            -1.0,
        ];
        let left: Vec<_> = values.into_iter().cycle().take(35).collect();
        let right: Vec<_> = values.into_iter().rev().cycle().take(35).collect();
        for length in 0..=32 {
            for tail in 0..=2 {
                let a = &left[1..1 + length];
                let b = &right[1..1 + length + tail];
                let an = crate::vector::hnsw::vector_norm(a);
                let bn = crate::vector::hnsw::vector_norm(b);
                assert_matches(a, b, an, bn);
                assert_matches(b, a, bn, an);
                assert_matches(a, b, 0.0, bn);
                assert_matches(a, b, an, 0.0);
                // Exercise both clamp limits without relying on normalized inputs.
                assert_matches(a, b, 1.0, 1.0);
            }
        }
    }

    #[test]
    fn batched_f64_query_and_fused_add_match_scalar_bits() {
        let mut runner = proptest::test_runner::TestRunner::default();
        let strategy = (
            prop::collection::vec(any::<u32>(), 0..34),
            prop::collection::vec(any::<u32>(), 34..35),
        );
        runner
            .run(&strategy, |(left, rights)| {
                let clear = |bits: u32| f32::from_bits(bits & 0xfeff_ffff);
                let left: Vec<f32> = left.into_iter().map(clear).collect();
                let length = left.len();
                let rights: Vec<f32> = rights.into_iter().map(clear).collect();
                // Four different vectors of the query's length.
                let slices: [&[f32]; 4] = std::array::from_fn(|v| &rights[v..v + length.min(30)]);
                let left = &left[..length.min(30)];
                let left64: Vec<f64> = left.iter().map(|&x| f64::from(x)).collect();
                let ln = crate::vector::hnsw::vector_norm(left);
                let rns: [f64; 4] =
                    std::array::from_fn(|v| crate::vector::hnsw::vector_norm(slices[v]));
                let expected: [u64; 4] =
                    std::array::from_fn(|v| scalar(left, slices[v], ln, rns[v]).to_bits());
                for fma in [false, true] {
                    let actual = scalar4_q64_with(&left64, slices, ln, rns, fma).map(f64::to_bits);
                    prop_assert_eq!(actual, expected);
                    // Whatever tier the CPU offers (avx+fma, avx or scalar) must agree too.
                    let kernel = CosineKernel::select();
                    prop_assert_eq!(
                        kernel
                            .score4_q64(&left64, slices, ln, rns)
                            .map(f64::to_bits),
                        expected
                    );
                    prop_assert_eq!(
                        kernel.score4(left, slices, ln, rns).map(f64::to_bits),
                        expected
                    );
                }
                Ok(())
            })
            .unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        #[test]
        fn finite_vectors_match_scalar_bits(
            left in prop::collection::vec(any::<u32>(), 0..34),
            right in prop::collection::vec(any::<u32>(), 0..34),
        ) {
            // Clear one exponent bit to retain signs, subnormals and a broad
            // exponent range without allowing NaN or infinity.
            let left: Vec<_> = left.into_iter().map(|bits| f32::from_bits(bits & 0xfeff_ffff)).collect();
            let right: Vec<_> = right.into_iter().map(|bits| f32::from_bits(bits & 0xfeff_ffff)).collect();
            assert_matches(&left, &right, crate::vector::hnsw::vector_norm(&left), crate::vector::hnsw::vector_norm(&right));
        }
    }
}
