use crate::embedder::EMBED_DIM;
use meridian_types::{ClaimId, EntityId, TimestampMs};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};

/// Encodes a `768 * f32` embedding vector to little-endian bytes for SQLite `embedding_f32` BLOB.
pub fn encode_f32_le(v: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(v.len() * 4);
    for &x in v {
        out.extend_from_slice(&x.to_le_bytes());
    }
    out
}

/// Decodes little-endian `f32` bytes from SQLite `embedding_f32` BLOB.
pub fn decode_f32_le(bytes: &[u8]) -> Vec<f32> {
    let n = bytes.len() / 4;
    let mut out = Vec::with_capacity(n);
    for chunk in bytes.chunks_exact(4) {
        out.push(f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
    }
    out
}

/// Quantizes an L2-normalized `f32` embedding vector to signed `i8` (`[-127, 127]`) + scale factor.
pub fn quantize_i8(v: &[f32]) -> ([i8; EMBED_DIM], f32) {
    let mut max_abs = 0.0f32;
    for &x in v.iter().take(EMBED_DIM) {
        let a = x.abs();
        if a > max_abs {
            max_abs = a;
        }
    }
    let scale = if max_abs > 1e-9 { max_abs / 127.0 } else { 1.0 };
    let inv = 1.0 / scale;
    let mut out = [0i8; EMBED_DIM];
    for (dst, &src) in out.iter_mut().zip(v.iter().take(EMBED_DIM)) {
        let q = (src * inv).round().clamp(-127.0, 127.0) as i8;
        *dst = q;
    }
    (out, scale)
}

/// Exact SIMD-accelerated dot product over `f32` slices (AVX2+FMA on x86_64, portable fallback).
#[inline]
pub fn dot_f32(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma")
        {
            // SAFETY: CPU feature support verified above; slices have equal length.
            return unsafe { dot_f32_avx2(a, b) };
        }
    }
    dot_f32_scalar(a, b)
}

fn dot_f32_scalar(a: &[f32], b: &[f32]) -> f32 {
    let mut s0 = 0.0f32;
    let mut s1 = 0.0f32;
    let mut s2 = 0.0f32;
    let mut s3 = 0.0f32;
    let chunks_a = a.chunks_exact(4);
    let chunks_b = b.chunks_exact(4);
    let rem_a = chunks_a.remainder();
    let rem_b = chunks_b.remainder();
    for (ca, cb) in chunks_a.zip(chunks_b) {
        s0 += ca[0] * cb[0];
        s1 += ca[1] * cb[1];
        s2 += ca[2] * cb[2];
        s3 += ca[3] * cb[3];
    }
    let mut sum = (s0 + s1) + (s2 + s3);
    for (&x, &y) in rem_a.iter().zip(rem_b.iter()) {
        sum += x * y;
    }
    sum
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn dot_f32_avx2(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::x86_64::*;
    let len = a.len().min(b.len());
    let mut i = 0usize;
    let mut acc0 = _mm256_setzero_ps();
    let mut acc1 = _mm256_setzero_ps();
    let pa = a.as_ptr();
    let pb = b.as_ptr();

    while i + 16 <= len {
        // SAFETY: i + 16 <= len
        unsafe {
            let va0 = _mm256_loadu_ps(pa.add(i));
            let vb0 = _mm256_loadu_ps(pb.add(i));
            acc0 = _mm256_fmadd_ps(va0, vb0, acc0);

            let va1 = _mm256_loadu_ps(pa.add(i + 8));
            let vb1 = _mm256_loadu_ps(pb.add(i + 8));
            acc1 = _mm256_fmadd_ps(va1, vb1, acc1);
        }
        i += 16;
    }

    let acc = _mm256_add_ps(acc0, acc1);
    let mut lanes = [0.0f32; 8];
    // SAFETY: lanes has 8 f32 elements
    unsafe { _mm256_storeu_ps(lanes.as_mut_ptr(), acc) };
    let mut sum = lanes.iter().sum::<f32>();
    while i < len {
        sum += a[i] * b[i];
        i += 1;
    }
    sum
}

/// Fast SIMD-accelerated signed `i8` dot product over 768-d quantized vectors.
#[inline]
pub fn dot_i8_768(a: &[i8; EMBED_DIM], b: &[i8; EMBED_DIM]) -> i32 {
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 checked above; both arrays are fixed 768 bytes.
            return unsafe { dot_i8_avx2_768(a, b) };
        }
    }
    dot_i8_scalar_768(a, b)
}

fn dot_i8_scalar_768(a: &[i8; EMBED_DIM], b: &[i8; EMBED_DIM]) -> i32 {
    let mut acc = 0i32;
    for i in 0..EMBED_DIM {
        acc += (a[i] as i32) * (b[i] as i32);
    }
    acc
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn dot_i8_avx2_768(a: &[i8; EMBED_DIM], b: &[i8; EMBED_DIM]) -> i32 {
    use std::arch::x86_64::*;
    let pa = a.as_ptr();
    let pb = b.as_ptr();
    let mut acc0 = _mm256_setzero_si256();
    let mut acc1 = _mm256_setzero_si256();
    let mut acc2 = _mm256_setzero_si256();
    let mut acc3 = _mm256_setzero_si256();
    let mut i = 0usize;

    // 768 = 12 * 64 -> 12 iterations of 4x16 i8 multiply-accumulate!
    while i < EMBED_DIM {
        // SAFETY: i + 64 <= 768
        unsafe {
            let a0 = _mm256_cvtepi8_epi16(_mm_loadu_si128(pa.add(i) as *const __m128i));
            let b0 = _mm256_cvtepi8_epi16(_mm_loadu_si128(pb.add(i) as *const __m128i));
            acc0 = _mm256_add_epi32(acc0, _mm256_madd_epi16(a0, b0));

            let a1 = _mm256_cvtepi8_epi16(_mm_loadu_si128(pa.add(i + 16) as *const __m128i));
            let b1 = _mm256_cvtepi8_epi16(_mm_loadu_si128(pb.add(i + 16) as *const __m128i));
            acc1 = _mm256_add_epi32(acc1, _mm256_madd_epi16(a1, b1));

            let a2 = _mm256_cvtepi8_epi16(_mm_loadu_si128(pa.add(i + 32) as *const __m128i));
            let b2 = _mm256_cvtepi8_epi16(_mm_loadu_si128(pb.add(i + 32) as *const __m128i));
            acc2 = _mm256_add_epi32(acc2, _mm256_madd_epi16(a2, b2));

            let a3 = _mm256_cvtepi8_epi16(_mm_loadu_si128(pa.add(i + 48) as *const __m128i));
            let b3 = _mm256_cvtepi8_epi16(_mm_loadu_si128(pb.add(i + 48) as *const __m128i));
            acc3 = _mm256_add_epi32(acc3, _mm256_madd_epi16(a3, b3));
        }
        i += 64;
    }

    let sum01 = _mm256_add_epi32(acc0, acc1);
    let sum23 = _mm256_add_epi32(acc2, acc3);
    let total = _mm256_add_epi32(sum01, sum23);
    let mut lanes = [0i32; 8];
    // SAFETY: lanes holds 8 i32 values
    unsafe { _mm256_storeu_si256(lanes.as_mut_ptr() as *mut __m256i, total) };
    lanes.iter().sum()
}

/// Metadata stored per indexed claim row for zero-SQL bi-temporal filtering during SIMD scan.
#[derive(Debug, Clone)]
pub struct SlabEntryMeta {
    pub claim_id: ClaimId,
    pub entity_id: EntityId,
    pub valid_from_ms: TimestampMs,
    pub valid_to_ms: Option<TimestampMs>,
    pub tx_from_ms: TimestampMs,
    pub tx_to_ms: Option<TimestampMs>,
    pub scale: f32,
}

impl SlabEntryMeta {
    #[inline]
    pub fn is_active_at(&self, valid_t: TimestampMs, tx_t: TimestampMs) -> bool {
        let v_ok =
            self.valid_from_ms <= valid_t && self.valid_to_ms.map(|v| valid_t < v).unwrap_or(true);
        let t_ok = self.tx_from_ms <= tx_t && self.tx_to_ms.map(|t| tx_t < t).unwrap_or(true);
        v_ok && t_ok
    }
}

/// Contiguous in-memory vector slab storing quantized `i8` vectors (for fast coarse SIMD scan)
/// alongside exact `f32` vectors (for top-256 exact rescore and MMR diversity calculation).
///
/// Exact bi-temporal filtering happens per-vector during scan, guaranteeing 0 index staleness
/// on supersessions and 100% determinism under DST.
#[derive(Debug, Default)]
pub struct VectorSlab {
    metas: Vec<SlabEntryMeta>,
    qvecs: Vec<[i8; EMBED_DIM]>,
    f32vecs: Vec<[f32; EMBED_DIM]>,
    index_by_claim: HashMap<ClaimId, usize>,
}

impl VectorSlab {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            metas: Vec::with_capacity(cap),
            qvecs: Vec::with_capacity(cap),
            f32vecs: Vec::with_capacity(cap),
            index_by_claim: HashMap::with_capacity(cap),
        }
    }

    pub fn len(&self) -> usize {
        self.metas.len()
    }

    pub fn is_empty(&self) -> bool {
        self.metas.is_empty()
    }

    pub fn clear(&mut self) {
        self.metas.clear();
        self.qvecs.clear();
        self.f32vecs.clear();
        self.index_by_claim.clear();
    }

    pub fn upsert(
        &mut self,
        claim_id: ClaimId,
        entity_id: EntityId,
        valid_from_ms: TimestampMs,
        valid_to_ms: Option<TimestampMs>,
        tx_from_ms: TimestampMs,
        tx_to_ms: Option<TimestampMs>,
        embedding: &[f32],
    ) {
        let mut f32_arr = [0.0f32; EMBED_DIM];
        let copy_n = embedding.len().min(EMBED_DIM);
        f32_arr[..copy_n].copy_from_slice(&embedding[..copy_n]);
        let (q_arr, scale) = quantize_i8(&f32_arr);

        let meta = SlabEntryMeta {
            claim_id,
            entity_id,
            valid_from_ms,
            valid_to_ms,
            tx_from_ms,
            tx_to_ms,
            scale,
        };

        if let Some(&idx) = self.index_by_claim.get(&claim_id) {
            self.metas[idx] = meta;
            self.qvecs[idx] = q_arr;
            self.f32vecs[idx] = f32_arr;
        } else {
            let idx = self.metas.len();
            self.metas.push(meta);
            self.qvecs.push(q_arr);
            self.f32vecs.push(f32_arr);
            self.index_by_claim.insert(claim_id, idx);
        }
    }

    pub fn update_temporal_bounds(
        &mut self,
        claim_id: ClaimId,
        valid_to_ms: Option<TimestampMs>,
        tx_to_ms: Option<TimestampMs>,
    ) {
        if let Some(&idx) = self.index_by_claim.get(&claim_id) {
            if let Some(vt) = valid_to_ms {
                self.metas[idx].valid_to_ms = Some(vt);
            }
            if let Some(tt) = tx_to_ms {
                self.metas[idx].tx_to_ms = Some(tt);
            }
        }
    }

    pub fn get_f32(&self, claim_id: ClaimId) -> Option<&[f32; EMBED_DIM]> {
        let &idx = self.index_by_claim.get(&claim_id)?;
        Some(&self.f32vecs[idx])
    }

    /// Scans all bi-temporally active claims with quantized SIMD `i8` coarse filter
    /// (parallelized deterministically across chunks when `len >= 8192`) and exact `f32` rescore
    /// over the top-256 coarse candidates, returning top `top_k` `(ClaimId, exact_cosine)`.
    pub fn search_top_k(
        &self,
        query_f32: &[f32],
        valid_t: TimestampMs,
        tx_t: TimestampMs,
        top_k: usize,
    ) -> Vec<(ClaimId, f32)> {
        if self.metas.is_empty() || top_k == 0 {
            return Vec::new();
        }

        let mut q_f32_arr = [0.0f32; EMBED_DIM];
        let copy_n = query_f32.len().min(EMBED_DIM);
        q_f32_arr[..copy_n].copy_from_slice(&query_f32[..copy_n]);
        let (q_i8, q_scale) = quantize_i8(&q_f32_arr);

        let coarse_k = top_k.max(256).min(self.metas.len());
        let n = self.metas.len();

        let coarse_candidates: Vec<(usize, f32)> = if n >= 4_096 {
            let workers = std::thread::available_parallelism()
                .map(|p| p.get().min(6))
                .unwrap_or(4);
            let chunk_size = n.div_ceil(workers);
            let metas = &self.metas;
            let qvecs = &self.qvecs;
            let partial_lists: Vec<Vec<(usize, f32)>> = std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(workers);
                for w in 0..workers {
                    let start = w * chunk_size;
                    if start >= n {
                        break;
                    }
                    let end = (start + chunk_size).min(n);
                    handles.push(scope.spawn(move || {
                        scan_range_coarse(
                            metas, qvecs, start, end, &q_i8, q_scale, valid_t, tx_t, coarse_k,
                        )
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| h.join().expect("simd scan worker panicked"))
                    .collect()
            });
            let mut merged = Vec::with_capacity(partial_lists.len() * coarse_k);
            for chunk in partial_lists {
                merged.extend(chunk);
            }
            keep_top_n_indexed(&mut merged, coarse_k);
            merged
        } else {
            scan_range_coarse(
                &self.metas,
                &self.qvecs,
                0,
                n,
                &q_i8,
                q_scale,
                valid_t,
                tx_t,
                coarse_k,
            )
        };

        // Exact f32 cosine rescore on top-256 coarse candidates
        let mut rescored: Vec<(ClaimId, f32)> = coarse_candidates
            .into_iter()
            .map(|(idx, _)| {
                let exact = dot_f32(&q_f32_arr, &self.f32vecs[idx]);
                (self.metas[idx].claim_id, exact)
            })
            .collect();

        // Deterministic sort: highest score first, tie-break by ClaimId ascending
        rescored.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        rescored.truncate(top_k);
        rescored
    }
}

#[derive(Clone, Copy)]
struct MinHeapItem {
    score: f32,
    idx: usize,
}

impl PartialEq for MinHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.idx == other.idx && self.score.to_bits() == other.score.to_bits()
    }
}

impl Eq for MinHeapItem {}

impl PartialOrd for MinHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MinHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reversed ordering so BinaryHeap acts as a min-heap on `score`
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| other.idx.cmp(&self.idx))
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_range_coarse(
    metas: &[SlabEntryMeta],
    qvecs: &[[i8; EMBED_DIM]],
    start: usize,
    end: usize,
    q_i8: &[i8; EMBED_DIM],
    q_scale: f32,
    valid_t: TimestampMs,
    tx_t: TimestampMs,
    k: usize,
) -> Vec<(usize, f32)> {
    #[cfg(target_arch = "x86_64")]
    let use_avx2 = std::arch::is_x86_feature_detected!("avx2");
    #[cfg(not(target_arch = "x86_64"))]
    let use_avx2 = false;

    let mut heap: BinaryHeap<MinHeapItem> = BinaryHeap::with_capacity(k + 1);
    let mut min_score = f32::NEG_INFINITY;

    for idx in start..end {
        let meta = &metas[idx];
        if !meta.is_active_at(valid_t, tx_t) {
            continue;
        }
        let raw = if use_avx2 {
            #[cfg(target_arch = "x86_64")]
            {
                // SAFETY: AVX2 checked once outside loop; both slices are 768 bytes.
                unsafe { dot_i8_avx2_768(q_i8, &qvecs[idx]) }
            }
            #[cfg(not(target_arch = "x86_64"))]
            {
                dot_i8_scalar_768(q_i8, &qvecs[idx])
            }
        } else {
            dot_i8_scalar_768(q_i8, &qvecs[idx])
        };
        let approx = (raw as f32) * q_scale * meta.scale;
        if heap.len() < k {
            heap.push(MinHeapItem { score: approx, idx });
            if heap.len() == k {
                min_score = heap.peek().map(|m| m.score).unwrap_or(f32::NEG_INFINITY);
            }
        } else if approx > min_score {
            heap.pop();
            heap.push(MinHeapItem { score: approx, idx });
            min_score = heap.peek().map(|m| m.score).unwrap_or(f32::NEG_INFINITY);
        }
    }
    heap.into_iter().map(|m| (m.idx, m.score)).collect()
}

fn keep_top_n_indexed(items: &mut Vec<(usize, f32)>, n: usize) {
    if items.len() > n {
        items.select_nth_unstable_by(n, |a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        items.truncate(n);
    }
}
