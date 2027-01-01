// Frame and Result conversions common to the Arrow and JSON row SDKs.

impl FetchOutput for Frame {
    fn into_frame(self) -> Result<Option<Frame>> {
        Ok(Some(self))
    }
}

impl FetchOutput for Option<Frame> {
    fn into_frame(self) -> Result<Option<Frame>> {
        Ok(self)
    }
}

impl<T: FetchOutput> FetchOutput for Result<T> {
    fn into_frame(self) -> Result<Option<Frame>> {
        self?.into_frame()
    }
}

impl<T: SyncOutput> SyncOutput for Result<T> {
    fn into_success(self) -> Result<Value> {
        self?.into_success()
    }
}
