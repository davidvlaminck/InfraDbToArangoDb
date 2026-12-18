from __future__ import annotations

import logging
import uuid
from typing import Any

from pyproj import Transformer
from shapely import wkt
from shapely.geometry import mapping
from shapely.ops import transform

BESTEK_EDGE_NAMESPACE = uuid.UUID("6f1c1e0a-6f4b-4b1e-9a3f-2c1a7d8e5b21")


class AssetBuilder:
    """Builds ArangoDB asset documents and derived bestekkoppelingen edges.

    Used by both the initial fill (step 2) and the daily sync (step 6) so both
    write assets with the same shape and full 36-character UUID keys.
    """

    def __init__(
        self,
        assettype_lookup: dict[str, str],
        beheerders_lookup: dict[str, str],
        transformer: Transformer,
    ):
        self.assettype_lookup = assettype_lookup
        self.beheerders_lookup = beheerders_lookup
        self.transformer = transformer

    def build(
        self,
        raw: dict[str, Any],
    ) -> tuple[dict[str, Any], list[dict[str, Any]]] | None:
        """Return ``(asset_document, bestekkoppelingen_edges)`` or ``None``.

        Returns ``None`` when the asset type is unknown, matching the initial
        fill behavior of skipping assets without a known asset type.
        """
        obj = self._normalize_asset_top_level_keys(raw)

        for k, v in list(obj.items()):
            if k.startswith("@"):
                continue
            if isinstance(v, (dict, list)):
                obj[k] = self._normalize_nested_keys(v)

        uri = obj.get("@type")
        assettype_key = self.assettype_lookup.get(uri)
        if not assettype_key:
            return None

        obj["_key"] = obj.get("@id", "").split("/")[-1][:36]
        obj["assettype_key"] = assettype_key

        self._enrich_geometry(obj)
        self._enrich_state_and_naampad(obj)
        self._enrich_toezicht_keys(obj)
        edges = self._collect_bestekkoppelingen(obj)
        return obj, edges

    @staticmethod
    def _normalize_asset_top_level_keys(raw: dict[str, Any]) -> dict[str, Any]:
        """Faster key normalization for assets.

        For assets we need the same *top-level* semantics as ``_transform_keys``
        (namespace grouping + '.'->'_'), but we avoid deep recursion for
        performance.
        """
        out: dict[str, Any] = {}
        for k, v in raw.items():
            if not k or k.startswith("@"):
                out[k] = v
                continue

            colon = k.find(":")
            if colon != -1:
                ns = k[:colon]
                field = k[colon + 1 :]
                if "." in field:
                    field = field.replace(".", "_")
                bucket = out.get(ns)
                if bucket is None or not isinstance(bucket, dict):
                    bucket = {}
                    out[ns] = bucket
                bucket[field] = v
                continue

            if "." in k:
                out[k.replace(".", "_")] = v
            else:
                out[k] = v
        return out

    @staticmethod
    def _normalize_nested_keys(obj: Any) -> Any:
        """Normalize keys recursively for nested dicts/lists."""
        if isinstance(obj, list):
            if not any(isinstance(i, (dict, list)) for i in obj):
                return obj
            return [AssetBuilder._normalize_nested_keys(i) for i in obj]

        if not isinstance(obj, dict):
            return obj

        needs_key_change = False
        has_child_containers = False
        for k, v in obj.items():
            if (":" in k) or ("." in k):
                needs_key_change = True
                break
            if isinstance(v, (dict, list)):
                has_child_containers = True

        if not needs_key_change and not has_child_containers:
            return obj

        out: dict[str, Any] = {}
        for k, v in obj.items():
            colon = k.find(":")
            k2 = k[colon + 1 :] if colon != -1 else k
            if "." in k2:
                k2 = k2.replace(".", "_")
            out[k2] = AssetBuilder._normalize_nested_keys(v)
        return out

    @staticmethod
    def _extract_wkt_from_obj(obj: dict[str, Any]) -> str | None:
        """Extract WKT string from known locations in an asset object."""
        if "geo" in obj and obj["geo"].get("Geometrie_log"):
            geometrie_dict = obj["geo"]["Geometrie_log"][0].get("DtcLog_geometrie")
            if geometrie_dict:
                return next(iter(geometrie_dict.values()), None)

        if "loc" in obj:
            loc = obj["loc"]
            if loc.get("Locatie_geometrie"):
                val = loc.get("Locatie_geometrie")
                if val:
                    return val
            pl = loc.get("Locatie_puntlocatie")
            if pl and pl != "":
                geom_container = pl.get("3Dpunt_puntgeometrie")
                if geom_container and geom_container != "":
                    if "DtcCoord.lambert72" in geom_container:
                        coords = geom_container["DtcCoord.lambert72"]
                        return (
                            "POINT Z "
                            f"({coords['DtcCoordLambert72.xcoordinaat']} "
                            f"{coords['DtcCoordLambert72.ycoordinaat']} "
                            f"{coords['DtcCoordLambert72.zcoordinaat']})"
                        )
                    if "DtcCoord.lambert2008" in geom_container:
                        coords = geom_container["DtcCoord.lambert2008"]
                        return (
                            "POINT Z "
                            f"({coords['DtcCoordLambert2008.xcoordinaat']} "
                            f"{coords['DtcCoordLambert2008.ycoordinaat']} "
                            f"{coords['DtcCoordLambert2008.zcoordinaat']})"
                        )
                    logging.error(f"Unknown geometry type: {geom_container}")
                    return None
        return None

    @staticmethod
    def _fast_point_wgs84_from_wkt3812(
        wkt_string: str,
        transformer: Transformer,
    ) -> dict[str, Any] | None:
        """Fast-path for common POINT/POINT Z WKT in EPSG:3812."""
        s = wkt_string.strip()
        if s.upper().startswith("SRID="):
            try:
                s = s.split(";", 1)[1].strip()
            except Exception:
                return None

        up = s.upper()
        if not up.startswith("POINT"):
            return None

        try:
            start = s.find("(")
            end = s.rfind(")")
            if start == -1 or end == -1 or end <= start:
                return None
            nums = s[start + 1 : end].replace(",", " ").split()
            if len(nums) < 2:
                return None
            x = float(nums[0])
            y = float(nums[1])
            lon, lat = transformer.transform(x, y)
            return {"type": "Point", "coordinates": [lon, lat]}
        except Exception:
            return None

    def _enrich_geometry(self, obj: dict[str, Any]) -> None:
        """Add ``wkt`` and GeoJSON ``geometry`` when a WKT is present."""
        wkt_string = self._extract_wkt_from_obj(obj)
        if not wkt_string:
            return

        obj["wkt"] = wkt_string

        geojson = self._fast_point_wgs84_from_wkt3812(wkt_string, self.transformer)
        if geojson is None:
            w = wkt_string
            if w.upper().startswith("SRID="):
                w = w.split(";", 1)[1]
            geom = wkt.loads(w)
            geojson = mapping(transform(self.transformer.transform, geom))
            if (
                geojson.get("type") == "Point"
                and len(geojson.get("coordinates", [])) >= 3
            ):
                geojson["coordinates"] = geojson["coordinates"][:2]

        obj["geometry"] = geojson

    @staticmethod
    def _enrich_state_and_naampad(obj: dict[str, Any]) -> None:
        """Add convenience fields derived from toestand + naampad."""
        if toestand := obj.get("AIMToestand_toestand"):
            obj["toestand"] = toestand.split("/")[-1]

        if naampad := obj.get("NaampadObject_naampad"):
            parts = naampad.split("/")
            obj["naampad_parts"] = parts
            if len(parts) >= 2:
                obj["naampad_parent"] = "/".join(parts[:-1])

    def _enrich_toezicht_keys(self, obj: dict[str, Any]) -> None:
        """Derive shortcut keys used elsewhere in queries/reports."""
        tzg = obj.get("tz")
        if not isinstance(tzg, dict):
            return

        tg_id = tzg.get("Toezicht_toezichtgroep", {}).get("DtcToezichtGroep_id")
        if tg_id:
            obj["toezichtgroep_key"] = tg_id[:8]

        toez_id = tzg.get("Toezicht_toezichter", {}).get("DtcToezichter_id")
        if toez_id:
            obj["toezichter_key"] = toez_id[:8]

        sb_ref = tzg.get("Schadebeheerder_schadebeheerder", {}).get(
            "DtcBeheerder_referentie"
        )
        if sb_ref:
            sb_key = self.beheerders_lookup.get(sb_ref)
            if sb_key:
                obj["beheerder_key"] = sb_key

    def _collect_bestekkoppelingen(self, obj: dict[str, Any]) -> list[dict[str, Any]]:
        """Convert bestekkoppelingen on the asset into edge documents."""
        bestek_koppelingen = obj.get("bs", {}).get("Bestek_bestekkoppeling")
        if not bestek_koppelingen:
            return []

        edges: list[dict[str, Any]] = []
        for volgnummer, koppeling in enumerate(bestek_koppelingen):
            bestek_id = koppeling["DtcBestekkoppeling_bestekId"][
                "DtcIdentificator_identificator"
            ]
            koppeling["_from"] = "assets/" + obj["_key"]
            koppeling["_to"] = "bestekken/" + bestek_id[:8]
            koppeling["_key"] = str(
                uuid.uuid5(
                    BESTEK_EDGE_NAMESPACE, f"{obj['_key']}:{bestek_id}:{volgnummer}"
                )
            )
            koppeling["volgnummer"] = volgnummer

            status_uri = koppeling.get("DtcBestekkoppeling_status")
            koppeling["status"] = status_uri.split("/")[-1] if status_uri else None
            edges.append(koppeling)
        return edges
