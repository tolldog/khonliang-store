from __future__ import annotations

import json
from io import BytesIO

import pymupdf
import pytest
from PIL import ExifTags, Image
from PIL.TiffImagePlugin import IFDRational

from store.docs import media


def test_jpeg_probe_and_render_handle_exif_cmyk_and_false_extension(tmp_path):
    path = tmp_path / "oriented.dat"
    exif = Image.Exif()
    exif[ExifTags.Base.Orientation] = 6
    exif[ExifTags.Base.Make] = "Synthetic Camera"
    exif[ExifTags.Base.XResolution] = IFDRational(300)
    exif[ExifTags.IFD.GPSInfo] = {1: "N", 2: (IFDRational(1), IFDRational(2), IFDRational(3))}
    Image.new("CMYK", (600, 300), (0, 255, 255, 0)).save(path, format="JPEG", exif=exif)

    got = media.probe(path)
    assert got == {
        "mime": "image/jpeg",
        "size": path.stat().st_size,
        "page_count": 1,
        "width": 300,
        "height": 600,
        "exif": {"Orientation": 6, "Make": "Synthetic Camera", "XResolution": 300.0},
        "pdf_info": {},
    }
    json.dumps(got, allow_nan=False)
    assert media.sniff_mime(path.read_bytes()) == "image/jpeg"
    with Image.open(BytesIO(media.render_page(path, 1, 120))) as thumbnail:
        assert thumbnail.format == "JPEG"
        assert thumbnail.mode == "RGB"
        assert thumbnail.size == (60, 120)
        assert not thumbnail.getexif()
        r, g, b = thumbnail.getpixel((30, 60))
        assert r > 240 and g < 15 and b < 15


def test_pdf_probe_render_correct_page_and_scale(tmp_path):
    path = tmp_path / "multipage.pdf"
    with pymupdf.open() as doc:
        doc.set_metadata({"title": "Synthetic maps"})
        doc.new_page(width=1600, height=1200)
        second = doc.new_page(width=1200, height=1600)
        second.draw_rect(second.rect, fill=(0, 0, 0))
        doc.save(path)
    got = media.probe(path)
    assert got["mime"] == "application/pdf"
    assert got["size"] == path.stat().st_size
    assert got["page_count"] == 2
    assert (got["width"], got["height"], got["exif"]) == (None, None, {})
    assert got["pdf_info"]["title"] == "Synthetic maps"
    with Image.open(BytesIO(media.render_page(path, 2, 120))) as thumb:
        assert thumb.size == (90, 120)
        assert thumb.getpixel((45, 60)) == (0, 0, 0)
    with pytest.raises(ValueError, match="out of range"):
        media.render_page(path, 3, 120)


def test_tiff_16bit_pages_render_and_hash_in_order(tmp_path):
    path = tmp_path / "frames.tif"
    # 16-bit ramps in opposite directions. For a plain convert('L'), both
    # would clip to white; the renderer must keep the tonal differences.
    first_row = b"".join(sample.to_bytes(2, "little") for sample in range(8192, 57344, 768))
    first = Image.frombytes("I;16", (64, 32), first_row * 32)
    second = first.transpose(Image.Transpose.FLIP_LEFT_RIGHT)
    first.save(path, save_all=True, append_images=[second], tiffinfo={274: 6})

    got = media.probe(path)
    assert (got["mime"], got["page_count"]) == ("image/tiff", 2)
    assert (got["width"], got["height"]) == (32, 64)
    for page, descending in [(1, False), (2, True)]:
        with Image.open(BytesIO(media.render_page(path, page, 32))) as raster:
            assert raster.size == (16, 32)
            top, bottom = raster.getpixel((8, 2)), raster.getpixel((8, 29))
            assert 20 < min(top, bottom) < 80
            assert 170 < max(top, bottom) < 230
            assert (top > bottom) is descending

    # Both ramps become vertical when oriented; horizontal dHash then sees
    # no left-to-right differences. Without rotation the hashes discriminate.
    assert media.page_dhashes(path) == ["0000000000000000", "0000000000000000"]
    first.save(path, save_all=True, append_images=[second])
    hashes = media.page_dhashes(path)
    assert hashes == ["0000000000000000", "ffffffffffffffff"]
    assert media.page_dhashes(path, max_pages=1) == hashes[:1]


def test_dhash_survives_jpeg_reencode_and_resize_but_detects_different_page(tmp_path):
    original = tmp_path / "original.png"
    reencoded = tmp_path / "smaller.jpg"
    different = tmp_path / "different.png"
    ramp = bytes(range(16, 240))
    pattern = Image.frombytes("L", (224, 168), b"".join(ramp if y < 84 else ramp[::-1] for y in range(168)))
    pattern.save(original)
    pattern.resize((111, 83), Image.Resampling.LANCZOS).save(reencoded, quality=55)
    pattern.transpose(Image.Transpose.FLIP_LEFT_RIGHT).save(different)
    digest, resized_digest, other_digest = (
        media.page_dhashes(p)[0] for p in (original, reencoded, different)
    )
    assert len(digest) == 16
    assert media.hamming(digest, resized_digest) <= 6
    assert media.hamming(digest, other_digest) > 6


def test_probe_render_and_hash_reject_over_pixel_budget(tmp_path, monkeypatch):
    path = tmp_path / "large.png"
    Image.new("RGB", (101, 100)).save(path)
    monkeypatch.setattr(media, "_MAX_PIXELS", 10_000)
    for operation in (media.probe, media.page_dhashes, lambda p: media.render_page(p, 1, 12)):
        with pytest.raises(ValueError, match="pixel limit"):
            operation(path)

    pdf = tmp_path / "vector.pdf"
    with pymupdf.open() as doc:
        doc.new_page(width=1000, height=1000)
        doc.save(pdf)
    with pytest.raises(ValueError, match="pixel limit"):
        media.render_page(pdf, 1, 101)
    with Image.open(BytesIO(media.render_page(pdf, 1, 100))) as raster:
        assert raster.size == (100, 100)
