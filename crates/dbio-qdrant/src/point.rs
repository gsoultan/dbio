//! Points: written from borrowed parts, and read where they lie in a
//! response.

use crate::error::{Error, Result};
use crate::proto::{self, Fields, Floats, Varints};
use crate::value::{FromValue, Map, Value, ValueRef, write_map};

/// A point's id: a number, or a UUID in its text form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PointId<'a> {
    /// A number.
    Num(u64),
    /// A UUID, such as `5c56c793-69f3-4fbf-87e6-c4bf54c28c26`.
    Uuid(&'a str),
}

impl From<u64> for PointId<'_> {
    fn from(n: u64) -> Self {
        PointId::Num(n)
    }
}

impl<'a> From<&'a str> for PointId<'a> {
    fn from(s: &'a str) -> Self {
        PointId::Uuid(s)
    }
}

impl std::fmt::Display for PointId<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PointId::Num(n) => write!(f, "{n}"),
            PointId::Uuid(s) => f.write_str(s),
        }
    }
}

impl<'a> PointId<'a> {
    pub(crate) fn write(&self, b: &mut Vec<u8>, field: u32) -> Result<()> {
        proto::message(b, field, |b| {
            match *self {
                PointId::Num(n) => proto::uint(b, 1, n),
                PointId::Uuid(s) => proto::bytes(b, 2, s.as_bytes()),
            }
            Ok(())
        })
    }

    pub(crate) fn read(b: &'a [u8]) -> Result<Self> {
        let mut id = PointId::Num(0);
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => id = PointId::Num(v.u64()?),
                2 => id = PointId::Uuid(v.str()?),
                _ => {}
            }
        }
        Ok(id)
    }
}

/// A vector to write: dense, or sparse.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Vector<'a> {
    /// A dense vector.
    Dense(&'a [f32]),
    /// A sparse vector: `values` at `indices`, zeros elsewhere.
    Sparse {
        /// Where the values are.
        indices: &'a [u32],
        /// The values.
        values: &'a [f32],
    },
}

impl Vector<'_> {
    /// Writes the fields of a `qdrant.Vector`.
    fn write(&self, b: &mut Vec<u8>) -> Result<()> {
        match *self {
            Vector::Dense(v) => proto::message(b, 101, |b| {
                proto::floats(b, 1, v);
                Ok(())
            }),
            Vector::Sparse { indices, values } => {
                if indices.len() != values.len() {
                    return Err(Error::Usage("a sparse vector with more indices than values, or fewer"));
                }
                proto::message(b, 102, |b| {
                    proto::floats(b, 1, values);
                    proto::varints(b, 2, indices.iter().map(|&i| u64::from(i)));
                    Ok(())
                })
            }
        }
    }
}

/// A point to write: its id, its vector or named vectors, and its payload.
/// Borrowed, so building one allocates nothing.
///
/// ```
/// use dbio_qdrant::{Point, Value};
///
/// let payload = [("title", Value::from("The Rust Book"))];
/// let p = Point { id: 1.into(), vector: &[0.1, 0.2, 0.3], payload: &payload, ..Default::default() };
/// # let _ = p;
/// ```
#[derive(Clone, Copy, Debug)]
pub struct Point<'a> {
    /// The id.
    pub id: PointId<'a>,
    /// The vector, in a collection of one unnamed vector; empty for none.
    pub vector: &'a [f32],
    /// The named vectors, dense or sparse, in a collection of several.
    pub vectors: &'a [(&'a str, Vector<'a>)],
    /// The payload.
    pub payload: &'a [(&'a str, Value<'a>)],
    /// More payload, as the text of a JSON object, its members written
    /// after `payload`'s; empty for none.
    pub payload_json: &'a str,
}

impl Default for Point<'_> {
    fn default() -> Self {
        Point { id: PointId::Num(0), vector: &[], vectors: &[], payload: &[], payload_json: "" }
    }
}

impl Point<'_> {
    /// Writes the fields of a `PointStruct`.
    pub(crate) fn write(&self, b: &mut Vec<u8>) -> Result<()> {
        self.id.write(b, 1)?;
        write_map(b, 3, self.payload, 0)?;
        if !self.payload_json.is_empty() {
            crate::json::write_fields(b, 3, self.payload_json)?;
        }
        if !self.vector.is_empty() && !self.vectors.is_empty() {
            return Err(Error::Usage("a point with both an unnamed vector and named ones"));
        }
        if self.vector.is_empty() && self.vectors.is_empty() {
            return Ok(());
        }
        proto::message(b, 4, |b| {
            if !self.vector.is_empty() {
                return proto::message(b, 1, |b| Vector::Dense(self.vector).write(b));
            }
            proto::message(b, 2, |b| {
                for (name, v) in self.vectors {
                    proto::message(b, 1, |b| {
                        proto::bytes(b, 1, name.as_bytes());
                        proto::message(b, 2, |b| v.write(b))
                    })?;
                }
                Ok(())
            })
        })
    }
}

/// Points written ahead, to upsert together: the buffer is kept, so a
/// batch built again allocates nothing once it has grown.
#[derive(Clone, Debug, Default)]
pub struct Batch {
    pub(crate) body: Vec<u8>,
    n: usize,
}

impl Batch {
    /// An empty batch.
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty batch with room for `bytes` of points.
    pub fn with_capacity(bytes: usize) -> Self {
        Batch { body: Vec::with_capacity(bytes), n: 0 }
    }

    /// Adds a point. A point that cannot be written leaves the batch as it
    /// was.
    pub fn add(&mut self, p: &Point<'_>) -> Result<()> {
        let at = self.body.len();
        let r = proto::message(&mut self.body, 3, |b| p.write(b));
        if r.is_err() {
            self.body.truncate(at);
        }
        r?;
        self.n += 1;
        Ok(())
    }

    /// How many points there are.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// Empties the batch, keeping its buffer.
    pub fn clear(&mut self) {
        self.body.clear();
        self.n = 0;
    }
}

/// A vector read from a response.
#[derive(Clone, Copy, Debug)]
pub enum VectorRef<'a> {
    /// A dense vector.
    Dense(Floats<'a>),
    /// A sparse vector.
    Sparse {
        /// Where the values are.
        indices: Varints<'a>,
        /// The values.
        values: Floats<'a>,
    },
}

impl<'a> VectorRef<'a> {
    /// Reads a `VectorOutput`, or a `Vector`.
    fn read(b: &'a [u8]) -> Result<Self> {
        let mut data = Floats::default();
        let mut legacy_indices = None;
        let mut out = None;
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                // The deprecated fields: the data, and sparse indices.
                1 => data = Floats::new(v.bytes()?)?,
                2 => legacy_indices = Some(Varints::new(crate::value::sub(v.bytes()?, 1)?)?),
                101 => out = Some(VectorRef::Dense(Floats::new(crate::value::sub(v.bytes()?, 1)?)?)),
                102 => {
                    let s = v.bytes()?;
                    let values = Floats::new(crate::value::sub(s, 1)?)?;
                    let indices = Varints::new(crate::value::sub(s, 2)?)?;
                    out = Some(VectorRef::Sparse { indices, values });
                }
                _ => {}
            }
        }
        Ok(match (out, legacy_indices) {
            (Some(v), _) => v,
            (None, Some(indices)) => VectorRef::Sparse { indices, values: data },
            (None, None) => VectorRef::Dense(data),
        })
    }

    /// The values of a dense vector; none for a sparse one.
    pub fn dense(&self) -> Option<Floats<'a>> {
        match *self {
            VectorRef::Dense(f) => Some(f),
            VectorRef::Sparse { .. } => None,
        }
    }
}

/// A point's vectors, read as they are wanted.
#[derive(Clone, Copy, Debug, Default)]
pub struct Vectors<'a> {
    b: &'a [u8],
}

impl<'a> Vectors<'a> {
    /// Whether the point came without vectors.
    pub fn is_empty(&self) -> bool {
        self.b.is_empty()
    }

    /// The unnamed vector, if the point has one.
    pub fn vector(&self) -> Result<Option<VectorRef<'a>>> {
        match Fields::new(self.b).find(1)? {
            Some(v) => VectorRef::read(v.bytes()?).map(Some),
            None => Ok(None),
        }
    }

    /// The vector named `name`, if the point has one.
    pub fn named(&self, name: &str) -> Result<Option<VectorRef<'a>>> {
        let named = crate::value::sub(self.b, 2)?;
        let mut found = None;
        let mut f = Fields::new(named);
        while let Some((n, v)) = f.next()? {
            if n != 1 {
                continue;
            }
            let entry = v.bytes()?;
            if crate::value::sub(entry, 1)? == name.as_bytes() {
                found = Some(VectorRef::read(crate::value::sub(entry, 2)?)?);
            }
        }
        Ok(found)
    }
}

/// A point read from a response, borrowed from it: its id, its payload and
/// vectors, and for a search, its score.
#[derive(Clone, Copy, Debug)]
pub struct PointRef<'a> {
    /// The id.
    pub id: PointId<'a>,
    /// The score of a search; 0 otherwise.
    pub score: f32,
    /// The payload.
    pub payload: Map<'a>,
    /// The vectors, if they were asked for.
    pub vectors: Vectors<'a>,
}

impl<'a> PointRef<'a> {
    /// Reads a `RetrievedPoint` or a `ScoredPoint`, whose vectors are field
    /// `vectors` and score field `score` (0 for none).
    pub(crate) fn read(b: &'a [u8], vectors: u32, score: u32) -> Result<Self> {
        let mut p = PointRef { id: PointId::Num(0), score: 0.0, payload: Map::new(b, 2), vectors: Vectors::default() };
        let mut f = Fields::new(b);
        while let Some((n, v)) = f.next()? {
            match n {
                1 => p.id = PointId::read(v.bytes()?)?,
                2 => {
                    v.bytes()?;
                }
                _ if n == vectors => p.vectors = Vectors { b: v.bytes()? },
                _ if n == score && score != 0 => p.score = v.f32()?,
                _ => {}
            }
        }
        Ok(p)
    }

    /// The payload field `key`, as `T`.
    pub fn get<T: FromValue<'a>>(&self, key: &str) -> Result<T> {
        self.payload.get(key)
    }

    /// The payload field `key`, if there is one.
    pub fn value(&self, key: &str) -> Result<Option<ValueRef<'a>>> {
        self.payload.value(key)
    }
}

/// The points of a response, read one at a time where they lie.
#[derive(Debug)]
pub struct Points<'a> {
    fields: Fields<'a>,
    field: u32,
    vectors: u32,
    score: u32,
    /// The next page's offset, for a scroll.
    next: Option<PointId<'a>>,
}

impl<'a> Points<'a> {
    pub(crate) fn new(b: &'a [u8], field: u32, vectors: u32, score: u32) -> Self {
        Points { fields: Fields::new(b), field, vectors, score, next: None }
    }

    pub(crate) fn with_next(mut self, next: Option<PointId<'a>>) -> Self {
        self.next = next;
        self
    }

    /// The next point.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<PointRef<'a>>> {
        while let Some((n, v)) = self.fields.next()? {
            if n == self.field {
                return PointRef::read(v.bytes()?, self.vectors, self.score).map(Some);
            }
        }
        Ok(None)
    }

    /// How many bytes of the response are left to read: the points after
    /// these are its last as many bytes.
    pub(crate) fn left(&self) -> usize {
        self.fields.left()
    }

    /// The offset of the next page of a scroll; `None` after the last.
    pub fn next_offset(&self) -> Option<PointId<'a>> {
        self.next
    }

    /// How many points are left.
    pub fn count(&self) -> Result<usize> {
        let mut f = self.fields;
        let mut n = 0;
        while let Some((num, _)) = f.next()? {
            if num == self.field {
                n += 1;
            }
        }
        Ok(n)
    }
}

/// A nearest-neighbour search.
#[derive(Clone, Copy, Debug, Default)]
pub struct Search<'a> {
    /// What to search near.
    pub vector: &'a [f32],
    /// Which of the collection's named vectors to compare it with; empty
    /// for the unnamed one.
    pub vector_name: &'a str,
    /// Limits the search to the points it selects.
    pub filter: Option<&'a crate::Filter<'a>>,
    /// How many to return: 10 if 0.
    pub limit: u64,
    /// How many of the nearest to skip first.
    pub offset: u64,
    /// Leaves out points scoring worse.
    pub score_threshold: Option<f32>,
    /// Returns each point's payload.
    pub with_payload: bool,
    /// Returns each point's vectors.
    pub with_vectors: bool,
    /// Widens the search for better recall at more cost.
    pub hnsw_ef: u64,
    /// Compares with every point instead of using the index.
    pub exact: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn written_and_read() {
        let payload = [("name", Value::from("a")), ("n", Value::from(3))];
        let named = [
            ("dense", Vector::Dense(&[1.0, 2.0])),
            ("sparse", Vector::Sparse { indices: &[3, 9], values: &[0.5, 0.25] }),
        ];
        let mut batch = Batch::new();
        batch.add(&Point { id: 7.into(), vector: &[1.0, 2.0, 3.0], payload: &payload, ..Default::default() }).unwrap();
        batch
            .add(&Point { id: "5c56c793-69f3-4fbf-87e6-c4bf54c28c26".into(), vectors: &named, ..Default::default() })
            .unwrap();
        assert!(batch.add(&Point { vector: &[1.0], vectors: &named, ..Default::default() }).is_err());
        assert_eq!(batch.len(), 2);
        // A PointStruct reads as a RetrievedPoint with its vectors at 4,
        // its payload at 3.
        let mut points = Points::new(&batch.body, 3, 4, 0);
        let p = points.next().unwrap().unwrap();
        assert_eq!(p.id, PointId::Num(7));
        let first = {
            let mut f = Fields::new(&batch.body);
            f.next().unwrap().unwrap().1.bytes().unwrap()
        };
        let payload = Map::new(first, 3);
        assert_eq!(payload.get::<&str>("name").unwrap(), "a");
        assert_eq!(payload.get::<i64>("n").unwrap(), 3);
        let v = p.vectors.vector().unwrap().unwrap().dense().unwrap();
        assert_eq!(v.iter().collect::<Vec<_>>(), [1.0, 2.0, 3.0]);
        let p = points.next().unwrap().unwrap();
        assert_eq!(p.id, PointId::Uuid("5c56c793-69f3-4fbf-87e6-c4bf54c28c26"));
        assert!(p.payload.is_empty());
        let d = p.vectors.named("dense").unwrap().unwrap().dense().unwrap();
        assert_eq!(d.len(), 2);
        let VectorRef::Sparse { indices, values } = p.vectors.named("sparse").unwrap().unwrap() else { panic!() };
        assert_eq!(indices.iter().collect::<Vec<_>>(), [3, 9]);
        assert_eq!(values.iter().collect::<Vec<_>>(), [0.5, 0.25]);
        assert!(p.vectors.named("none").unwrap().is_none());
        assert!(points.next().unwrap().is_none());
    }
}
