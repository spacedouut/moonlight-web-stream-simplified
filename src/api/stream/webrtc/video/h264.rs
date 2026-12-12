use bytes::{Bytes, BytesMut};

const FUA_NALU_TYPE: u8 = 28;
const SPS_NALU_TYPE: u8 = 7;
const PPS_NALU_TYPE: u8 = 8;
const AUD_NALU_TYPE: u8 = 9;
const FILLER_NALU_TYPE: u8 = 12;
const FUA_HEADER_SIZE: usize = 2;
const STAPA_HEADER_SIZE: usize = 1;
const STAPA_NALU_LENGTH_SIZE: usize = 2;
const NALU_TYPE_BITMASK: u8 = 0x1f;
const NALU_REF_IDC_BITMASK: u8 = 0x60;
const OUTPUT_STAP_AHEADER: u8 = 0x78;

/// Packetizes one H264 NAL unit at a time.
///
/// `rtc`'s H264 payloader accepts an Annex B byte stream and scans it for
/// start codes. Sunshine already gives us one NAL per buffer, so that scan is
/// a second linear pass over every byte of video. This keeps the same RTP
/// packetization behavior without the extra pass.
#[derive(Debug, Clone, Default)]
pub struct H264NalPayloader {
    sps_nalu: Option<Bytes>,
    pps_nalu: Option<Bytes>,
}

impl H264NalPayloader {
    pub fn payload_nalu_into(&mut self, nalu: &Bytes, mtu: usize, payloads: &mut Vec<Bytes>) {
        if nalu.is_empty() || mtu == 0 {
            return;
        }

        let nalu_type = nalu[0] & NALU_TYPE_BITMASK;
        let nalu_ref_idc = nalu[0] & NALU_REF_IDC_BITMASK;

        if nalu_type == AUD_NALU_TYPE || nalu_type == FILLER_NALU_TYPE {
            return;
        }
        if nalu_type == SPS_NALU_TYPE {
            // Parameter sets are retained for later keyframes; don't let those
            // small slices keep an entire video frame allocation alive.
            self.sps_nalu = Some(Bytes::copy_from_slice(nalu));
            return;
        }
        if nalu_type == PPS_NALU_TYPE {
            self.pps_nalu = Some(Bytes::copy_from_slice(nalu));
            return;
        }

        if let (Some(sps_nalu), Some(pps_nalu)) = (&self.sps_nalu, &self.pps_nalu) {
            let sps_len = (sps_nalu.len() as u16).to_be_bytes();
            let pps_len = (pps_nalu.len() as u16).to_be_bytes();

            let mut stap_a_nalu = Vec::with_capacity(
                STAPA_HEADER_SIZE
                    + STAPA_NALU_LENGTH_SIZE
                    + sps_nalu.len()
                    + STAPA_NALU_LENGTH_SIZE
                    + pps_nalu.len(),
            );
            stap_a_nalu.push(OUTPUT_STAP_AHEADER);
            stap_a_nalu.extend(sps_len);
            stap_a_nalu.extend_from_slice(sps_nalu);
            stap_a_nalu.extend(pps_len);
            stap_a_nalu.extend_from_slice(pps_nalu);
            if stap_a_nalu.len() <= mtu {
                payloads.push(Bytes::from(stap_a_nalu));
            }
            self.sps_nalu = None;
            self.pps_nalu = None;
        }

        if nalu.len() <= mtu {
            payloads.push(nalu.clone());
            return;
        }

        let max_fragment_size = mtu as isize - FUA_HEADER_SIZE as isize;
        let mut nalu_data_index = 1isize;
        let nalu_data_length = nalu.len() as isize - nalu_data_index;
        let mut nalu_data_remaining = nalu_data_length;

        if max_fragment_size.min(nalu_data_remaining) <= 0 {
            return;
        }

        let fragment_count = (nalu_data_length as usize).div_ceil(max_fragment_size as usize);
        let mut out =
            BytesMut::with_capacity(nalu_data_length as usize + fragment_count * FUA_HEADER_SIZE);
        while nalu_data_remaining > 0 {
            let current_fragment_size = max_fragment_size.min(nalu_data_remaining);

            out.extend_from_slice(&[FUA_NALU_TYPE | nalu_ref_idc]);

            let mut fu_header = nalu_type;
            if nalu_data_remaining == nalu_data_length {
                fu_header |= 1 << 7;
            } else if nalu_data_remaining - current_fragment_size == 0 {
                fu_header |= 1 << 6;
            }
            out.extend_from_slice(&[fu_header]);

            out.extend_from_slice(
                &nalu[nalu_data_index as usize..(nalu_data_index + current_fragment_size) as usize],
            );
            payloads.push(out.split().freeze());

            nalu_data_remaining -= current_fragment_size;
            nalu_data_index += current_fragment_size;
        }
    }
}

#[cfg(test)]
mod tests {
    use rtc::rtp::{codec::h264::H264Payloader, packetizer::Payloader};

    use super::*;

    const MTU: usize = 1188;

    fn legacy_outputs(inputs: &[Bytes]) -> Vec<Bytes> {
        let mut payloader = H264Payloader::default();
        let mut outputs = Vec::new();
        for input in inputs {
            outputs.extend(
                payloader
                    .payload(MTU, input)
                    .expect("h264 packetization failed"),
            );
        }
        outputs
    }

    fn direct_outputs(inputs: &[Bytes]) -> Vec<Bytes> {
        let mut payloader = H264NalPayloader::default();
        let mut outputs = Vec::new();
        for input in inputs {
            payloader.payload_nalu_into(input, MTU, &mut outputs);
        }
        outputs
    }

    #[test]
    fn matches_rtc_for_small_nalus() {
        let inputs = vec![
            Bytes::from_static(&[0x67, 1, 2, 3]),
            Bytes::from_static(&[0x68, 4, 5]),
            Bytes::from_static(&[0x65, 6, 7, 8, 9]),
            Bytes::from_static(&[0x61, 10, 11]),
        ];

        assert_eq!(direct_outputs(&inputs), legacy_outputs(&inputs));
    }

    #[test]
    fn matches_rtc_for_fragmented_nalus() {
        let mut large = vec![0x65];
        large.extend(std::iter::repeat_n(0x55, 5_000));
        let inputs = vec![Bytes::from(large)];

        let direct = direct_outputs(&inputs);
        let legacy = legacy_outputs(&inputs);
        assert_eq!(direct, legacy);
        assert!(direct.len() > 1);
    }

    #[test]
    fn skips_access_unit_delimiters_and_filler() {
        let inputs = vec![
            Bytes::from_static(&[0x09, 0]),
            Bytes::from_static(&[0x0c, 0, 0]),
        ];

        assert!(direct_outputs(&inputs).is_empty());
        assert_eq!(direct_outputs(&inputs), legacy_outputs(&inputs));
    }
}
