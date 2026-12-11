//! A value refreshed after `ttl`, still served up to `max_stale` when refreshing fails.

use std::time::{Duration, Instant};

pub struct Cached<T> {
    ttl: Duration,
    max_stale: Duration,
    value: Option<(Instant, T)>,
}

impl<T: Clone> Cached<T> {
    pub fn new(ttl: Duration, max_stale: Duration) -> Self {
        Cached {
            ttl,
            max_stale,
            value: None,
        }
    }

    pub fn get<E>(&mut self, now: Instant, load: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        if let Some((at, value)) = &self.value {
            if now.duration_since(*at) < self.ttl {
                return Ok(value.clone());
            }
        }
        match load() {
            Ok(value) => {
                self.value = Some((now, value.clone()));
                Ok(value)
            }
            Err(error) => match &self.value {
                Some((at, value)) if now.duration_since(*at) < self.max_stale => Ok(value.clone()),
                _ => Err(error),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serves_fresh_then_stale_then_fails() {
        let mut cached = Cached::new(Duration::from_secs(10), Duration::from_secs(60));
        let start = Instant::now();
        assert_eq!(cached.get(start, || Ok::<_, ()>(1)), Ok(1));
        assert_eq!(cached.get(start + Duration::from_secs(5), || Ok::<_, ()>(2)), Ok(1));
        assert_eq!(cached.get(start + Duration::from_secs(20), || Err(())), Ok(1));
        assert_eq!(cached.get(start + Duration::from_secs(90), || Err(())), Err(()));
    }
}
