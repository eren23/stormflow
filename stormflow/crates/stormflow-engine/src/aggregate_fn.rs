use std::collections::{BTreeMap, HashSet};

use stormflow_core::types::Value;
use stormflow_core::window::{AccumulatorState, AggregateFunction};

// ---------------------------------------------------------------------------
// Accumulator state types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct CountState {
    pub count: i64,
}

impl AccumulatorState for CountState {
    fn serialize(&self) -> Vec<u8> {
        self.count.to_le_bytes().to_vec()
    }
    fn reset(&mut self) {
        self.count = 0;
    }
    fn clone_state(&self) -> Box<dyn AccumulatorState> {
        Box::new(self.clone())
    }
}

#[derive(Debug, Clone)]
pub struct SumState {
    pub sum: f64,
    pub has_value: bool,
}

impl AccumulatorState for SumState {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = self.sum.to_le_bytes().to_vec();
        buf.push(if self.has_value { 1 } else { 0 });
        buf
    }
    fn reset(&mut self) {
        self.sum = 0.0;
        self.has_value = false;
    }
    fn clone_state(&self) -> Box<dyn AccumulatorState> {
        Box::new(self.clone())
    }
}

#[derive(Debug, Clone)]
pub struct AvgState {
    pub sum: f64,
    pub count: i64,
}

impl AccumulatorState for AvgState {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = self.sum.to_le_bytes().to_vec();
        buf.extend_from_slice(&self.count.to_le_bytes());
        buf
    }
    fn reset(&mut self) {
        self.sum = 0.0;
        self.count = 0;
    }
    fn clone_state(&self) -> Box<dyn AccumulatorState> {
        Box::new(self.clone())
    }
}

/// MinState uses a BTreeMap<OrderedFloat, count> so we can retract values.
#[derive(Debug, Clone)]
pub struct MinState {
    pub values: BTreeMap<OrderedFloat, u64>,
}

impl AccumulatorState for MinState {
    fn serialize(&self) -> Vec<u8> {
        let count = self.values.len() as u64;
        let mut buf = count.to_le_bytes().to_vec();
        for (k, v) in &self.values {
            buf.extend_from_slice(&k.0.to_le_bytes());
            buf.extend_from_slice(&v.to_le_bytes());
        }
        buf
    }
    fn reset(&mut self) {
        self.values.clear();
    }
    fn clone_state(&self) -> Box<dyn AccumulatorState> {
        Box::new(self.clone())
    }
}

/// MaxState uses a BTreeMap<OrderedFloat, count> so we can retract values.
#[derive(Debug, Clone)]
pub struct MaxState {
    pub values: BTreeMap<OrderedFloat, u64>,
}

impl AccumulatorState for MaxState {
    fn serialize(&self) -> Vec<u8> {
        let count = self.values.len() as u64;
        let mut buf = count.to_le_bytes().to_vec();
        for (k, v) in &self.values {
            buf.extend_from_slice(&k.0.to_le_bytes());
            buf.extend_from_slice(&v.to_le_bytes());
        }
        buf
    }
    fn reset(&mut self) {
        self.values.clear();
    }
    fn clone_state(&self) -> Box<dyn AccumulatorState> {
        Box::new(self.clone())
    }
}

#[derive(Debug, Clone)]
pub struct FirstState {
    pub value: Option<Value>,
}

impl AccumulatorState for FirstState {
    fn serialize(&self) -> Vec<u8> {
        match &self.value {
            Some(v) => format!("{}", v).into_bytes(),
            None => vec![],
        }
    }
    fn reset(&mut self) {
        self.value = None;
    }
    fn clone_state(&self) -> Box<dyn AccumulatorState> {
        Box::new(self.clone())
    }
}

#[derive(Debug, Clone)]
pub struct LastState {
    pub value: Option<Value>,
}

impl AccumulatorState for LastState {
    fn serialize(&self) -> Vec<u8> {
        match &self.value {
            Some(v) => format!("{}", v).into_bytes(),
            None => vec![],
        }
    }
    fn reset(&mut self) {
        self.value = None;
    }
    fn clone_state(&self) -> Box<dyn AccumulatorState> {
        Box::new(self.clone())
    }
}

#[derive(Debug)]
pub struct CountDistinctState {
    pub seen: HashSet<String>,
}

impl Clone for CountDistinctState {
    fn clone(&self) -> Self {
        Self {
            seen: self.seen.clone(),
        }
    }
}

impl AccumulatorState for CountDistinctState {
    fn serialize(&self) -> Vec<u8> {
        let count = self.seen.len() as u64;
        count.to_le_bytes().to_vec()
    }
    fn reset(&mut self) {
        self.seen.clear();
    }
    fn clone_state(&self) -> Box<dyn AccumulatorState> {
        Box::new(self.clone())
    }
}

// ---------------------------------------------------------------------------
// OrderedFloat wrapper for BTreeMap keys
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct OrderedFloat(pub f64);

impl PartialEq for OrderedFloat {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}
impl Eq for OrderedFloat {}

impl PartialOrd for OrderedFloat {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedFloat {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

// ---------------------------------------------------------------------------
// Downcast helper
// ---------------------------------------------------------------------------

fn downcast_acc<T: 'static>(acc: &dyn AccumulatorState) -> &T {
    let any = acc as *const dyn AccumulatorState as *const T;
    unsafe { &*any }
}

fn downcast_acc_mut<T: 'static>(acc: &mut dyn AccumulatorState) -> &mut T {
    let any = acc as *mut dyn AccumulatorState as *mut T;
    unsafe { &mut *any }
}

// ---------------------------------------------------------------------------
// COUNT
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct CountAggregate;

impl AggregateFunction for CountAggregate {
    fn create_accumulator(&self) -> Box<dyn AccumulatorState> {
        Box::new(CountState { count: 0 })
    }

    fn add(&self, accumulator: &mut dyn AccumulatorState, value: &Value) {
        if !value.is_null() {
            let state = downcast_acc_mut::<CountState>(accumulator);
            state.count += 1;
        }
    }

    fn get_result(&self, accumulator: &dyn AccumulatorState) -> Value {
        let state = downcast_acc::<CountState>(accumulator);
        Value::BigInt(state.count)
    }

    fn merge(&self, a: &mut dyn AccumulatorState, b: &dyn AccumulatorState) {
        let sa = downcast_acc_mut::<CountState>(a);
        let sb = downcast_acc::<CountState>(b);
        sa.count += sb.count;
    }
}

// ---------------------------------------------------------------------------
// SUM
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct SumAggregate;

impl AggregateFunction for SumAggregate {
    fn create_accumulator(&self) -> Box<dyn AccumulatorState> {
        Box::new(SumState {
            sum: 0.0,
            has_value: false,
        })
    }

    fn add(&self, accumulator: &mut dyn AccumulatorState, value: &Value) {
        if let Some(f) = value.to_f64() {
            let state = downcast_acc_mut::<SumState>(accumulator);
            state.sum += f;
            state.has_value = true;
        }
    }

    fn get_result(&self, accumulator: &dyn AccumulatorState) -> Value {
        let state = downcast_acc::<SumState>(accumulator);
        if state.has_value {
            Value::Double(state.sum)
        } else {
            Value::Null
        }
    }

    fn merge(&self, a: &mut dyn AccumulatorState, b: &dyn AccumulatorState) {
        let sa = downcast_acc_mut::<SumState>(a);
        let sb = downcast_acc::<SumState>(b);
        if sb.has_value {
            sa.sum += sb.sum;
            sa.has_value = true;
        }
    }
}

// ---------------------------------------------------------------------------
// AVG
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct AvgAggregate;

impl AggregateFunction for AvgAggregate {
    fn create_accumulator(&self) -> Box<dyn AccumulatorState> {
        Box::new(AvgState {
            sum: 0.0,
            count: 0,
        })
    }

    fn add(&self, accumulator: &mut dyn AccumulatorState, value: &Value) {
        if let Some(f) = value.to_f64() {
            let state = downcast_acc_mut::<AvgState>(accumulator);
            state.sum += f;
            state.count += 1;
        }
    }

    fn get_result(&self, accumulator: &dyn AccumulatorState) -> Value {
        let state = downcast_acc::<AvgState>(accumulator);
        if state.count > 0 {
            Value::Double(state.sum / state.count as f64)
        } else {
            Value::Null
        }
    }

    fn merge(&self, a: &mut dyn AccumulatorState, b: &dyn AccumulatorState) {
        let sa = downcast_acc_mut::<AvgState>(a);
        let sb = downcast_acc::<AvgState>(b);
        sa.sum += sb.sum;
        sa.count += sb.count;
    }
}

// ---------------------------------------------------------------------------
// MIN (with retract support via BTreeMap)
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct MinAggregate;

impl AggregateFunction for MinAggregate {
    fn create_accumulator(&self) -> Box<dyn AccumulatorState> {
        Box::new(MinState {
            values: BTreeMap::new(),
        })
    }

    fn add(&self, accumulator: &mut dyn AccumulatorState, value: &Value) {
        if let Some(f) = value.to_f64() {
            let state = downcast_acc_mut::<MinState>(accumulator);
            *state.values.entry(OrderedFloat(f)).or_insert(0) += 1;
        }
    }

    fn get_result(&self, accumulator: &dyn AccumulatorState) -> Value {
        let state = downcast_acc::<MinState>(accumulator);
        match state.values.keys().next() {
            Some(of) => Value::Double(of.0),
            None => Value::Null,
        }
    }

    fn merge(&self, a: &mut dyn AccumulatorState, b: &dyn AccumulatorState) {
        let sa = downcast_acc_mut::<MinState>(a);
        let sb = downcast_acc::<MinState>(b);
        for (k, v) in &sb.values {
            *sa.values.entry(k.clone()).or_insert(0) += v;
        }
    }
}

impl MinAggregate {
    /// Retract a previously added value.
    pub fn retract(accumulator: &mut dyn AccumulatorState, value: &Value) {
        if let Some(f) = value.to_f64() {
            let state = downcast_acc_mut::<MinState>(accumulator);
            let key = OrderedFloat(f);
            if let Some(count) = state.values.get_mut(&key) {
                *count -= 1;
                if *count == 0 {
                    state.values.remove(&key);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// MAX (with retract support via BTreeMap)
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct MaxAggregate;

impl AggregateFunction for MaxAggregate {
    fn create_accumulator(&self) -> Box<dyn AccumulatorState> {
        Box::new(MaxState {
            values: BTreeMap::new(),
        })
    }

    fn add(&self, accumulator: &mut dyn AccumulatorState, value: &Value) {
        if let Some(f) = value.to_f64() {
            let state = downcast_acc_mut::<MaxState>(accumulator);
            *state.values.entry(OrderedFloat(f)).or_insert(0) += 1;
        }
    }

    fn get_result(&self, accumulator: &dyn AccumulatorState) -> Value {
        let state = downcast_acc::<MaxState>(accumulator);
        match state.values.keys().next_back() {
            Some(of) => Value::Double(of.0),
            None => Value::Null,
        }
    }

    fn merge(&self, a: &mut dyn AccumulatorState, b: &dyn AccumulatorState) {
        let sa = downcast_acc_mut::<MaxState>(a);
        let sb = downcast_acc::<MaxState>(b);
        for (k, v) in &sb.values {
            *sa.values.entry(k.clone()).or_insert(0) += v;
        }
    }
}

impl MaxAggregate {
    /// Retract a previously added value.
    pub fn retract(accumulator: &mut dyn AccumulatorState, value: &Value) {
        if let Some(f) = value.to_f64() {
            let state = downcast_acc_mut::<MaxState>(accumulator);
            let key = OrderedFloat(f);
            if let Some(count) = state.values.get_mut(&key) {
                *count -= 1;
                if *count == 0 {
                    state.values.remove(&key);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// FIRST
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct FirstAggregate;

impl AggregateFunction for FirstAggregate {
    fn create_accumulator(&self) -> Box<dyn AccumulatorState> {
        Box::new(FirstState { value: None })
    }

    fn add(&self, accumulator: &mut dyn AccumulatorState, value: &Value) {
        let state = downcast_acc_mut::<FirstState>(accumulator);
        if state.value.is_none() && !value.is_null() {
            state.value = Some(value.clone());
        }
    }

    fn get_result(&self, accumulator: &dyn AccumulatorState) -> Value {
        let state = downcast_acc::<FirstState>(accumulator);
        state.value.clone().unwrap_or(Value::Null)
    }

    fn merge(&self, a: &mut dyn AccumulatorState, b: &dyn AccumulatorState) {
        let sa = downcast_acc_mut::<FirstState>(a);
        let sb = downcast_acc::<FirstState>(b);
        if sa.value.is_none() {
            sa.value = sb.value.clone();
        }
    }
}

// ---------------------------------------------------------------------------
// LAST
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct LastAggregate;

impl AggregateFunction for LastAggregate {
    fn create_accumulator(&self) -> Box<dyn AccumulatorState> {
        Box::new(LastState { value: None })
    }

    fn add(&self, accumulator: &mut dyn AccumulatorState, value: &Value) {
        if !value.is_null() {
            let state = downcast_acc_mut::<LastState>(accumulator);
            state.value = Some(value.clone());
        }
    }

    fn get_result(&self, accumulator: &dyn AccumulatorState) -> Value {
        let state = downcast_acc::<LastState>(accumulator);
        state.value.clone().unwrap_or(Value::Null)
    }

    fn merge(&self, a: &mut dyn AccumulatorState, b: &dyn AccumulatorState) {
        let sa = downcast_acc_mut::<LastState>(a);
        let sb = downcast_acc::<LastState>(b);
        if sb.value.is_some() {
            sa.value = sb.value.clone();
        }
    }
}

// ---------------------------------------------------------------------------
// COUNT DISTINCT
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct CountDistinctAggregate;

impl AggregateFunction for CountDistinctAggregate {
    fn create_accumulator(&self) -> Box<dyn AccumulatorState> {
        Box::new(CountDistinctState {
            seen: HashSet::new(),
        })
    }

    fn add(&self, accumulator: &mut dyn AccumulatorState, value: &Value) {
        if !value.is_null() {
            let state = downcast_acc_mut::<CountDistinctState>(accumulator);
            state.seen.insert(format!("{}", value));
        }
    }

    fn get_result(&self, accumulator: &dyn AccumulatorState) -> Value {
        let state = downcast_acc::<CountDistinctState>(accumulator);
        Value::BigInt(state.seen.len() as i64)
    }

    fn merge(&self, a: &mut dyn AccumulatorState, b: &dyn AccumulatorState) {
        let sa = downcast_acc_mut::<CountDistinctState>(a);
        let sb = downcast_acc::<CountDistinctState>(b);
        for v in &sb.seen {
            sa.seen.insert(v.clone());
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // -- COUNT ----------------------------------------------------------------

    #[test]
    fn test_count_empty() {
        let agg = CountAggregate;
        let acc = agg.create_accumulator();
        assert_eq!(agg.get_result(acc.as_ref()), Value::BigInt(0));
    }

    #[test]
    fn test_count_values() {
        let agg = CountAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(1));
        agg.add(acc.as_mut(), &Value::Int(2));
        agg.add(acc.as_mut(), &Value::Int(3));
        assert_eq!(agg.get_result(acc.as_ref()), Value::BigInt(3));
    }

    #[test]
    fn test_count_skips_null() {
        let agg = CountAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(1));
        agg.add(acc.as_mut(), &Value::Null);
        agg.add(acc.as_mut(), &Value::Int(3));
        assert_eq!(agg.get_result(acc.as_ref()), Value::BigInt(2));
    }

    #[test]
    fn test_count_merge() {
        let agg = CountAggregate;
        let mut a = agg.create_accumulator();
        let mut b = agg.create_accumulator();
        agg.add(a.as_mut(), &Value::Int(1));
        agg.add(b.as_mut(), &Value::Int(2));
        agg.add(b.as_mut(), &Value::Int(3));
        agg.merge(a.as_mut(), b.as_ref());
        assert_eq!(agg.get_result(a.as_ref()), Value::BigInt(3));
    }

    #[test]
    fn test_count_reset() {
        let agg = CountAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(1));
        acc.reset();
        assert_eq!(agg.get_result(acc.as_ref()), Value::BigInt(0));
    }

    // -- SUM ------------------------------------------------------------------

    #[test]
    fn test_sum_empty() {
        let agg = SumAggregate;
        let acc = agg.create_accumulator();
        assert!(agg.get_result(acc.as_ref()).is_null());
    }

    #[test]
    fn test_sum_values() {
        let agg = SumAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Int(20));
        agg.add(acc.as_mut(), &Value::Int(30));
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 60.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_sum_skips_null() {
        let agg = SumAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(5));
        agg.add(acc.as_mut(), &Value::Null);
        agg.add(acc.as_mut(), &Value::Int(15));
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 20.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_sum_merge() {
        let agg = SumAggregate;
        let mut a = agg.create_accumulator();
        let mut b = agg.create_accumulator();
        agg.add(a.as_mut(), &Value::Double(1.5));
        agg.add(b.as_mut(), &Value::Double(2.5));
        agg.merge(a.as_mut(), b.as_ref());
        match agg.get_result(a.as_ref()) {
            Value::Double(v) => assert!((v - 4.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    // -- AVG ------------------------------------------------------------------

    #[test]
    fn test_avg_empty() {
        let agg = AvgAggregate;
        let acc = agg.create_accumulator();
        assert!(agg.get_result(acc.as_ref()).is_null());
    }

    #[test]
    fn test_avg_values() {
        let agg = AvgAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Int(20));
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 15.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_avg_skips_null() {
        let agg = AvgAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Null);
        agg.add(acc.as_mut(), &Value::Int(30));
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 20.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_avg_merge() {
        let agg = AvgAggregate;
        let mut a = agg.create_accumulator();
        let mut b = agg.create_accumulator();
        agg.add(a.as_mut(), &Value::Int(10));
        agg.add(b.as_mut(), &Value::Int(30));
        agg.merge(a.as_mut(), b.as_ref());
        match agg.get_result(a.as_ref()) {
            Value::Double(v) => assert!((v - 20.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    // -- MIN ------------------------------------------------------------------

    #[test]
    fn test_min_empty() {
        let agg = MinAggregate;
        let acc = agg.create_accumulator();
        assert!(agg.get_result(acc.as_ref()).is_null());
    }

    #[test]
    fn test_min_values() {
        let agg = MinAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(30));
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Int(20));
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 10.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_min_retract() {
        let agg = MinAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Int(20));
        MinAggregate::retract(acc.as_mut(), &Value::Int(10));
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 20.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_min_retract_duplicate() {
        let agg = MinAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Int(20));
        MinAggregate::retract(acc.as_mut(), &Value::Int(10));
        // Still 10 because there were two copies
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 10.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_min_skips_null() {
        let agg = MinAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Null);
        agg.add(acc.as_mut(), &Value::Int(5));
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 5.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    // -- MAX ------------------------------------------------------------------

    #[test]
    fn test_max_empty() {
        let agg = MaxAggregate;
        let acc = agg.create_accumulator();
        assert!(agg.get_result(acc.as_ref()).is_null());
    }

    #[test]
    fn test_max_values() {
        let agg = MaxAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Int(30));
        agg.add(acc.as_mut(), &Value::Int(20));
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 30.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_max_retract() {
        let agg = MaxAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Int(30));
        MaxAggregate::retract(acc.as_mut(), &Value::Int(30));
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 10.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_max_skips_null() {
        let agg = MaxAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Null);
        agg.add(acc.as_mut(), &Value::Int(5));
        match agg.get_result(acc.as_ref()) {
            Value::Double(v) => assert!((v - 5.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    // -- FIRST ----------------------------------------------------------------

    #[test]
    fn test_first_empty() {
        let agg = FirstAggregate;
        let acc = agg.create_accumulator();
        assert!(agg.get_result(acc.as_ref()).is_null());
    }

    #[test]
    fn test_first_values() {
        let agg = FirstAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Int(20));
        assert_eq!(agg.get_result(acc.as_ref()), Value::Int(10));
    }

    #[test]
    fn test_first_skips_leading_null() {
        let agg = FirstAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Null);
        agg.add(acc.as_mut(), &Value::Int(5));
        assert_eq!(agg.get_result(acc.as_ref()), Value::Int(5));
    }

    // -- LAST -----------------------------------------------------------------

    #[test]
    fn test_last_empty() {
        let agg = LastAggregate;
        let acc = agg.create_accumulator();
        assert!(agg.get_result(acc.as_ref()).is_null());
    }

    #[test]
    fn test_last_values() {
        let agg = LastAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(10));
        agg.add(acc.as_mut(), &Value::Int(20));
        assert_eq!(agg.get_result(acc.as_ref()), Value::Int(20));
    }

    #[test]
    fn test_last_skips_trailing_null() {
        let agg = LastAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(5));
        agg.add(acc.as_mut(), &Value::Null);
        assert_eq!(agg.get_result(acc.as_ref()), Value::Int(5));
    }

    // -- COUNT DISTINCT -------------------------------------------------------

    #[test]
    fn test_count_distinct_empty() {
        let agg = CountDistinctAggregate;
        let acc = agg.create_accumulator();
        assert_eq!(agg.get_result(acc.as_ref()), Value::BigInt(0));
    }

    #[test]
    fn test_count_distinct_values() {
        let agg = CountDistinctAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(1));
        agg.add(acc.as_mut(), &Value::Int(2));
        agg.add(acc.as_mut(), &Value::Int(1));
        agg.add(acc.as_mut(), &Value::Int(3));
        assert_eq!(agg.get_result(acc.as_ref()), Value::BigInt(3));
    }

    #[test]
    fn test_count_distinct_skips_null() {
        let agg = CountDistinctAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(1));
        agg.add(acc.as_mut(), &Value::Null);
        agg.add(acc.as_mut(), &Value::Int(1));
        assert_eq!(agg.get_result(acc.as_ref()), Value::BigInt(1));
    }

    #[test]
    fn test_count_distinct_merge() {
        let agg = CountDistinctAggregate;
        let mut a = agg.create_accumulator();
        let mut b = agg.create_accumulator();
        agg.add(a.as_mut(), &Value::Int(1));
        agg.add(a.as_mut(), &Value::Int(2));
        agg.add(b.as_mut(), &Value::Int(2));
        agg.add(b.as_mut(), &Value::Int(3));
        agg.merge(a.as_mut(), b.as_ref());
        assert_eq!(agg.get_result(a.as_ref()), Value::BigInt(3));
    }

    // -- Serialize / clone / reset --------------------------------------------

    #[test]
    fn test_count_serialize() {
        let agg = CountAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(1));
        let bytes = acc.serialize();
        assert!(!bytes.is_empty());
    }

    #[test]
    fn test_sum_clone_state() {
        let agg = SumAggregate;
        let mut acc = agg.create_accumulator();
        agg.add(acc.as_mut(), &Value::Int(10));
        let cloned = acc.clone_state();
        match agg.get_result(cloned.as_ref()) {
            Value::Double(v) => assert!((v - 10.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_min_merge() {
        let agg = MinAggregate;
        let mut a = agg.create_accumulator();
        let mut b = agg.create_accumulator();
        agg.add(a.as_mut(), &Value::Int(20));
        agg.add(b.as_mut(), &Value::Int(5));
        agg.merge(a.as_mut(), b.as_ref());
        match agg.get_result(a.as_ref()) {
            Value::Double(v) => assert!((v - 5.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_max_merge() {
        let agg = MaxAggregate;
        let mut a = agg.create_accumulator();
        let mut b = agg.create_accumulator();
        agg.add(a.as_mut(), &Value::Int(5));
        agg.add(b.as_mut(), &Value::Int(20));
        agg.merge(a.as_mut(), b.as_ref());
        match agg.get_result(a.as_ref()) {
            Value::Double(v) => assert!((v - 20.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }
}
