const ADMISSION_STRIDE: u64 = 64;

pub struct ByteAdmission {
    debt: [u64; u64::BITS as usize],
}

impl Default for ByteAdmission {
    fn default() -> Self {
        Self {
            debt: [0; u64::BITS as usize],
        }
    }
}

impl ByteAdmission {
    pub fn admit_miss(&mut self, bytes: u64) -> bool {
        let Some(class) = bytes.checked_ilog2() else {
            return false;
        };
        let debt = &mut self.debt[class as usize];
        if *debt == 0 {
            return true;
        }
        *debt = debt.saturating_sub(bytes);
        false
    }

    pub fn record_admission(&mut self, bytes: u64) {
        if let Some(class) = bytes.checked_ilog2() {
            self.debt[class as usize] = bytes.saturating_mul(ADMISSION_STRIDE - 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arbitrary_byte_sizes_have_bounded_admission_debt() {
        let mut admission = ByteAdmission::default();
        assert!(!admission.admit_miss(0));
        admission.record_admission(0);

        let large = u64::MAX;
        assert!(admission.admit_miss(large));
        admission.record_admission(large);
        assert!(!admission.admit_miss(large));
        assert!(admission.admit_miss(large));

        assert!(admission.admit_miss(1));
        admission.record_admission(1);
        assert!(admission.admit_miss(2));
        for _ in 1..ADMISSION_STRIDE {
            assert!(!admission.admit_miss(1));
        }
        assert!(admission.admit_miss(1));
    }
}
