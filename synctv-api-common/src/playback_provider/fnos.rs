use futures::StreamExt;
use std::time::Duration;
use synctv_core::provider::{ExecutionControl, PlaybackTransportAction};
use synctv_core::provider::{FnosProvider, ProviderStore, ProviderStoreExt};
use synctv_core::service::FnosPlaybackProviderService;
use synctv_proto::playback_provider::fnos::{
    FnosImageResourceResponse, FnosResourceResponse, FnosSegmentResponse, FnosSubtitleResponse,
    FnosThumbnailResponse, GetFnosImageResourceRequest, GetFnosResourceRequest,
    GetFnosSegmentRequest, GetFnosSubtitleRequest, GetFnosThumbnailRequest,
};

use super::common::{
    HasPlaybackProviderAccessFields, HlsRewriteSigning, PlaybackProviderAccessRequest,
    PlaybackProviderApiRuntime, PlaybackTransportExecutorDeps, decode_playback_resource_owner,
    playback_provider_route_base, playback_transport_action_to_chunk_stream,
    verify_playback_provider_access_with_deps, verify_playback_resource_access_with_deps,
};
use crate::impls::ApiError;

const PROVIDER: &str = synctv_core::provider::FnosProvider::NAME;

pub struct FnosPlaybackProviderDeps<'a> {
    pub playback_provider_service: &'a FnosPlaybackProviderService,
    pub runtime: PlaybackProviderApiRuntime<'a>,
    pub request_control: Option<&'a ExecutionControl>,
}

pub type FnosResourceResponseStream = std::pin::Pin<
    Box<dyn futures::Stream<Item = Result<FnosResourceResponse, ApiError>> + Send + 'static>,
>;
pub type FnosSegmentResponseStream = std::pin::Pin<
    Box<dyn futures::Stream<Item = Result<FnosSegmentResponse, ApiError>> + Send + 'static>,
>;
pub type FnosSubtitleResponseStream = std::pin::Pin<
    Box<dyn futures::Stream<Item = Result<FnosSubtitleResponse, ApiError>> + Send + 'static>,
>;
pub type FnosThumbnailResponseStream = std::pin::Pin<
    Box<dyn futures::Stream<Item = Result<FnosThumbnailResponse, ApiError>> + Send + 'static>,
>;
pub type FnosImageResourceResponseStream = std::pin::Pin<
    Box<dyn futures::Stream<Item = Result<FnosImageResourceResponse, ApiError>> + Send + 'static>,
>;

// Only a verified FNOS manifest can register a rendition. The browser keeps
// its original signed URLs; never take a replacement host or track from it.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Rendition {
    mode: String,
    index: u32,
    burn: Option<u32>,
}

impl Rendition {
    fn current_key(&self, version: &str, viewer: &str) -> String {
        format!(
            "fnos:current:{version}:{viewer}:{}:{}:{:?}",
            self.mode, self.index, self.burn
        )
    }

    async fn remember(&self, store: &dyn ProviderStore, version: &str, viewer: &str, url: &str) {
        if !url.ends_with("/preset.m3u8") {
            return;
        }
        let ttl = Duration::from_hours(2);
        let key = mapping_key(version, viewer, url);
        if store.set(&key, self, ttl).await.is_err()
            || store
                .set(&self.current_key(version, viewer), &url, ttl)
                .await
                .is_err()
        {
            tracing::warn!("FNOS recovery map unavailable");
        }
        watch(store, version, url).await;
    }
}

fn mapping_key(version: &str, viewer: &str, url: &str) -> String {
    format!(
        "fnos:map:{viewer}:{}",
        FnosProvider::transcode_activity_key(version, url)
    )
}

async fn watch(store: &dyn ProviderStore, version: &str, url: &str) {
    let _ = store
        .set_raw(
            &FnosProvider::transcode_activity_key(version, url),
            b"1",
            Duration::from_secs(75),
        )
        .await;
}

// FNOS preset VOD uses zero-based numbered transport streams. Only replace
// the transcode directory. A signed key, other host or other format is never
// a candidate for a retry with the media credentials.
fn rebind_segment(old: &str, manifest: &str) -> Option<String> {
    let src = url::Url::parse(old).ok()?;
    let dst = url::Url::parse(manifest).ok()?;
    if src.as_str() != old
        || src.origin() != dst.origin()
        || !manifest.ends_with("/preset.m3u8")
        || src.query().is_some()
        || src.fragment().is_some()
    {
        return None;
    }
    let filename = src.path_segments()?.next_back()?;
    let number = filename.strip_suffix(".ts")?;
    if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(dst.join(filename).ok()?.to_string())
}

pub async fn get_fnos_resource(
    deps: FnosPlaybackProviderDeps<'_>,
    req: GetFnosResourceRequest,
) -> Result<FnosResourceResponseStream, ApiError> {
    crate::impls::validate_proto_request(&req)?;
    let (store, claims) = verify_playback_provider_access_with_deps(
        &deps.access_deps(),
        PROVIDER,
        PlaybackProviderAccessRequest {
            version: &req.version,
            resource: format!("resources/{}/{}", req.mode_name, req.media_index),
            signature: &req.sig,
            user_id: &req.uid,
            room_id: &req.rid,
            expires_at: req.exp,
            target_url: None,
        },
    )
    .await?;
    let resource = |expired_url| {
        deps.playback_provider_service.resource_action(
            &req.version,
            &req.mode_name,
            req.media_index as usize,
            &req.uid,
            req.burn_subtitle,
            expired_url,
            req.range.as_deref(),
            store.clone(),
            deps.request_control,
        )
    };
    let action = resource(None).await.map_err(ApiError::from)?;
    let segment_base = playback_provider_route_base(&req.rid, PROVIDER, &req.version, "segments");
    let transport = deps.chunk_deps_with_hls(&segment_base, &claims);
    let track = Rendition {
        mode: req.mode_name.clone(),
        index: req.media_index,
        burn: req.burn_subtitle,
    };
    let stream = if let PlaybackTransportAction::M3u8Rewrite { mut url, headers } = action {
        let mut response =
            super::common::fetch_manifest(&transport, &url, &headers, req.head).await?;
        if response.status() == reqwest::StatusCode::GONE {
            tracing::warn!(room=%req.rid,viewer=%req.uid,quality=req.media_index,"FNOS manifest 410; renewing rendition");
            let renewed = resource(Some(url.as_str())).await.map_err(ApiError::from)?;
            let PlaybackTransportAction::M3u8Rewrite {
                url: new_url,
                headers,
            } = renewed
            else {
                return Err(ApiError::ServiceUnavailable(
                    "FNOS expected HLS on renewal".into(),
                ));
            };
            url = new_url;
            response = super::common::fetch_manifest(&transport, &url, &headers, req.head).await?;
        }
        if response.status().is_success() {
            track
                .remember(store.as_ref(), &req.version, &req.uid, &url)
                .await;
        }
        super::common::rewrite_manifest_response(transport, response, None, req.head).await?
    } else {
        playback_transport_action_to_chunk_stream(transport, action, req.head).await?
    };
    Ok(Box::pin(stream.map(|chunk| {
        chunk.map(|chunk| FnosResourceResponse { chunk: Some(chunk) })
    })))
}

pub async fn get_fnos_segment(
    deps: FnosPlaybackProviderDeps<'_>,
    req: GetFnosSegmentRequest,
) -> Result<FnosSegmentResponseStream, ApiError> {
    crate::impls::validate_proto_request(&req)?;
    let (store, claims) = verify_playback_provider_access_with_deps(
        &deps.access_deps(),
        PROVIDER,
        PlaybackProviderAccessRequest {
            version: &req.version,
            resource: "segments".to_string(),
            signature: &req.sig,
            user_id: &req.uid,
            room_id: &req.rid,
            expires_at: req.exp,
            target_url: Some(&req.target_url),
        },
    )
    .await?;
    let started = std::time::Instant::now();
    let rendition = store
        .get::<Rendition>(&mapping_key(&req.version, &req.uid, &req.target_url))
        .await
        .ok()
        .flatten();
    let mut target = req.target_url.clone();
    if let Some(track) = &rendition
        && let Ok(Some(current)) = store
            .get::<String>(&track.current_key(&req.version, &req.uid))
            .await
        && let Some(rebound) = rebind_segment(&target, &current)
    {
        target = rebound;
    }
    let segment_base = playback_provider_route_base(&req.rid, PROVIDER, &req.version, "segments");
    let transport = deps.chunk_deps_with_hls(&segment_base, &claims);
    let mut retried = false;
    let stream = loop {
        let action = deps
            .playback_provider_service
            .segment_action(
                &req.version,
                target.clone(),
                req.range.as_deref(),
                store.clone(),
                deps.request_control,
            )
            .await
            .map_err(ApiError::from)?;
        let mut stream =
            playback_transport_action_to_chunk_stream(transport, action, req.head).await?;
        // Inspect the status chunk before committing headers or any bytes.
        let Some(first) = stream.next().await else {
            break stream;
        };
        let first = first?;
        let status = first.status;
        if status == 410
            && !retried
            && let Some(track) = &rendition
            && let Some((dir, _)) = target.rsplit_once('/')
        {
            let expired = format!("{dir}/preset.m3u8");
            if rebind_segment(&target, &expired).is_some() {
                tracing::warn!(room=%req.rid, viewer=%req.uid, quality=track.index,"FNOS segment 410; renewing rendition");
                let action = deps
                    .playback_provider_service
                    .resource_action(
                        &req.version,
                        &track.mode,
                        track.index as usize,
                        &req.uid,
                        track.burn,
                        Some(&expired),
                        None,
                        store.clone(),
                        deps.request_control,
                    )
                    .await
                    .map_err(ApiError::from)?;
                if let PlaybackTransportAction::M3u8Rewrite { url, .. } = action
                    && let Some(new_target) = rebind_segment(&target, &url)
                {
                    track
                        .remember(store.as_ref(), &req.version, &req.uid, &url)
                        .await;
                    target = new_target;
                    retried = true;
                    continue;
                }
            }
        }
        if rendition.is_some() && matches!(status, 200 | 206) {
            watch(store.as_ref(), &req.version, &target).await;
        }
        tracing::info!(room=%req.rid,viewer=%req.uid,quality=?rendition.as_ref().map(|r|r.index),
            status,retried,wait_ms=started.elapsed().as_millis() as u64,"FNOS segment");
        break Box::pin(futures::stream::once(async move { Ok(first) }).chain(stream))
            as super::common::PlaybackProviderChunkStream;
    };
    Ok(Box::pin(stream.map(|chunk| {
        chunk.map(|chunk| FnosSegmentResponse { chunk: Some(chunk) })
    })))
}

pub async fn get_fnos_subtitle(
    deps: FnosPlaybackProviderDeps<'_>,
    req: GetFnosSubtitleRequest,
) -> Result<FnosSubtitleResponseStream, ApiError> {
    crate::impls::validate_proto_request(&req)?;
    let (store, _) = verify_playback_provider_access_with_deps(
        &deps.access_deps(),
        PROVIDER,
        PlaybackProviderAccessRequest {
            version: &req.version,
            resource: format!("subtitles/{}/{}", req.mode_name, req.subtitle_index),
            signature: &req.sig,
            user_id: &req.uid,
            room_id: &req.rid,
            expires_at: req.exp,
            target_url: None,
        },
    )
    .await?;
    let action = deps
        .playback_provider_service
        .subtitle_action(
            &req.version,
            &req.mode_name,
            req.subtitle_index as usize,
            store,
            deps.request_control,
        )
        .await
        .map_err(ApiError::from)?;
    let stream =
        playback_transport_action_to_chunk_stream(deps.chunk_deps(), action, false).await?;
    Ok(Box::pin(stream.map(|chunk| {
        chunk.map(|chunk| FnosSubtitleResponse { chunk: Some(chunk) })
    })))
}

pub async fn get_fnos_thumbnail(
    deps: FnosPlaybackProviderDeps<'_>,
    req: GetFnosThumbnailRequest,
) -> Result<FnosThumbnailResponseStream, ApiError> {
    crate::impls::validate_proto_request(&req)?;
    let (store, _) = verify_playback_provider_access_with_deps(
        &deps.access_deps(),
        PROVIDER,
        PlaybackProviderAccessRequest {
            version: &req.version,
            resource: "thumbnail".to_string(),
            signature: &req.sig,
            user_id: &req.uid,
            room_id: &req.rid,
            expires_at: req.exp,
            target_url: None,
        },
    )
    .await?;
    let action = deps
        .playback_provider_service
        .thumbnail_action(&req.version, store, deps.request_control)
        .await
        .map_err(ApiError::from)?;
    let stream =
        playback_transport_action_to_chunk_stream(deps.chunk_deps(), action, false).await?;
    Ok(Box::pin(stream.map(|chunk| {
        chunk.map(|chunk| FnosThumbnailResponse { chunk: Some(chunk) })
    })))
}

pub async fn get_fnos_image_resource(
    deps: FnosPlaybackProviderDeps<'_>,
    req: GetFnosImageResourceRequest,
) -> Result<FnosImageResourceResponseStream, ApiError> {
    crate::impls::validate_proto_request(&req)?;
    let scope = crate::fnos_thumbnail_urls::FnosThumbnailScope {
        server_id: &req.server_id,
        credential_owner_id: &req.credential_owner_id,
        image_path: &req.image_path,
        width: req.width,
    };
    let version = crate::fnos_thumbnail_urls::signature_version(scope);
    let claims = verify_playback_resource_access_with_deps(
        &deps.access_deps(),
        PROVIDER,
        PlaybackProviderAccessRequest {
            version: &version,
            resource: "thumbnail".to_string(),
            signature: &req.sig,
            user_id: &req.uid,
            room_id: &req.rid,
            expires_at: req.exp,
            target_url: None,
        },
    )
    .await?;
    let credential_owner_id =
        decode_playback_resource_owner(deps.runtime.public_id_codec, &req.credential_owner_id)?;
    let room_id = deps
        .runtime
        .public_id_codec
        .decode_room_id(&claims.room_id)
        .map_err(|error| ApiError::InvalidInput(format!("Invalid room_id: {error}")))?;
    deps.access_deps()
        .validate_resource_owner_access(&room_id, &credential_owner_id)
        .await?;
    let action = deps
        .playback_provider_service
        .image_resource_action(
            credential_owner_id,
            &req.server_id,
            &req.image_path,
            req.width,
        )
        .await
        .map_err(ApiError::from)?;
    let stream =
        playback_transport_action_to_chunk_stream(deps.chunk_deps(), action, false).await?;
    Ok(Box::pin(stream.map(|chunk| {
        chunk.map(|chunk| FnosImageResourceResponse { chunk: Some(chunk) })
    })))
}

crate::impl_has_playback_provider_access_fields!(FnosPlaybackProviderDeps<'a>);

impl<'a> FnosPlaybackProviderDeps<'a> {
    fn chunk_deps(&self) -> PlaybackTransportExecutorDeps<'a> {
        PlaybackTransportExecutorDeps {
            proxy_signing_key: self.runtime.proxy_signing_key,
            proxy_http_client: self.runtime.proxy_http_client,
            ssrf_guard: self.runtime.ssrf_guard,
            proxy_slice_cache: self.runtime.proxy_slice_cache,
            request_control: self.request_control,
            hls_rewrite: None,
        }
    }

    fn chunk_deps_with_hls(
        &self,
        segment_base: &'a str,
        claims: &'a crate::proxy_signature::ProxyUrlClaims,
    ) -> PlaybackTransportExecutorDeps<'a> {
        PlaybackTransportExecutorDeps {
            hls_rewrite: Some(HlsRewriteSigning {
                segment_base,
                claims,
                resource: "segments",
            }),
            ..self.chunk_deps()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_only_rebinds_numbered_fnos_segments_on_the_same_server() {
        let old = "http://media.test/v/media/old/00042.ts";
        let new = "http://media.test/v/media/new/preset.m3u8";
        assert_eq!(
            rebind_segment(old, new).as_deref(),
            Some("http://media.test/v/media/new/00042.ts")
        );
        for invalid in [
            "key.ts",
            "00042.ts?token=abc",
            "../00042.ts",
            "00042.ts#x",
            "1.m3u8",
            ".ts",
        ] {
            assert!(
                rebind_segment(&format!("http://media.test/v/media/old/{invalid}"), new).is_none()
            );
        }
        assert!(rebind_segment(old, "http://elsewhere.test/v/media/new/preset.m3u8").is_none());
        assert!(rebind_segment(old, "http://media.test/v/media/new/master.m3u8").is_none());
    }

    #[test]
    fn recovery_cache_separates_viewers_tracks_and_versions() {
        let a = Rendition {
            mode: "proxy_direct".into(),
            index: 4,
            burn: None,
        };
        let key = a.current_key("v", "a");
        assert_ne!(key, a.current_key("v", "b"));
        assert_ne!(key, a.current_key("v2", "a"));
        assert_ne!(
            key,
            Rendition {
                burn: Some(0),
                ..a.clone()
            }
            .current_key("v", "a")
        );
        assert_ne!(key, Rendition { index: 5, ..a }.current_key("v", "a"));
    }
}
