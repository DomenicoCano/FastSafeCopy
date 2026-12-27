use crate::types::{DriveHardware, DriveInfo, MediaClass, ResourceKey};
use std::ffi::OsStr;
use std::os::windows::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
use windows::core::PCWSTR;
use windows::Win32::Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE};
use windows::Win32::Storage::FileSystem::{
    CreateFileW, GetDiskFreeSpaceExW, GetDriveTypeW, GetLogicalDrives, GetVolumeInformationW,
    FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
};
use windows::Win32::System::Ioctl::{
    PropertyStandardQuery, StorageAdapterProperty, StorageDeviceSeekPenaltyProperty,
    DEVICE_SEEK_PENALTY_DESCRIPTOR, IOCTL_STORAGE_GET_DEVICE_NUMBER, IOCTL_STORAGE_QUERY_PROPERTY,
    STORAGE_ADAPTER_DESCRIPTOR, STORAGE_DEVICE_NUMBER, STORAGE_PROPERTY_QUERY,
};
use windows::Win32::System::IO::DeviceIoControl;

const DRIVE_REMOVABLE: u32 = 2;
const DRIVE_FIXED: u32 = 3;
const DRIVE_REMOTE: u32 = 4;
const DRIVE_RAMDISK: u32 = 6;

const BUS_TYPE_USB: u32 = 7;
const BUS_TYPE_SATA: u32 = 11;
const BUS_TYPE_NVME: u32 = 17;

const FSCTL_GET_RETRIEVAL_POINTERS: u32 = 0x0009_0073;
const ERROR_MORE_DATA_WIN32: u32 = 234;

#[repr(C)]
struct StartingVcnInputBuffer {
    starting_vcn: i64,
}

#[repr(C)]
#[derive(Default)]
struct RetrievalPointersBufferOne {
    extent_count: u32,
    _pad: u32,
    starting_vcn: i64,
    next_vcn: i64,
    lcn: i64,
}

fn to_wide_null(s: &str) -> Vec<u16> {
    OsStr::new(s).encode_wide().chain(Some(0)).collect()
}

fn wide_buf_to_string(buf: &[u16]) -> String {
    let len = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
    String::from_utf16_lossy(&buf[..len])
}

/// Enumerate mounted local/external drives with hardware bus and seek-penalty metadata.
/// Uses `dwDesiredAccess = 0` for DeviceIoControl so it succeeds without Administrator rights.
pub fn probe_drives() -> Vec<DriveInfo> {
    let mask = unsafe { GetLogicalDrives() };
    let mut drives = Vec::new();

    for bit in 0..26u32 {
        if (mask & (1 << bit)) == 0 {
            continue;
        }
        let letter = (b'A' + bit as u8) as char;
        let root_str = format!("{letter}:\\");
        let root_w = to_wide_null(&root_str);
        let drive_type = unsafe { GetDriveTypeW(PCWSTR(root_w.as_ptr())) };
        if drive_type != DRIVE_FIXED && drive_type != DRIVE_REMOVABLE && drive_type != DRIVE_RAMDISK {
            if drive_type != DRIVE_REMOTE {
                continue;
            }
        }

        let mut label_buf = [0u16; 256];
        let mut fs_buf = [0u16; 64];
        let mut label = String::new();
        let mut fs_name = String::new();

        unsafe {
            if GetVolumeInformationW(
                PCWSTR(root_w.as_ptr()),
                Some(&mut label_buf),
                None,
                None,
                None,
                Some(&mut fs_buf),
            )
            .is_ok()
            {
                label = wide_buf_to_string(&label_buf);
                fs_name = wide_buf_to_string(&fs_buf);
            }
        }

        let mut free_bytes = 0u64;
        let mut total_bytes = 0u64;
        unsafe {
            let _ = GetDiskFreeSpaceExW(
                PCWSTR(root_w.as_ptr()),
                Some(&mut free_bytes),
                Some(&mut total_bytes),
                None,
            );
        }

        let hardware = if drive_type == DRIVE_REMOTE {
            DriveHardware {
                volume_root: root_str.clone(),
                physical_disk_id: None,
                media_class: MediaClass::NetworkOrUnknown,
                bus_type: 0,
                incurs_seek_penalty: None,
            }
        } else {
            probe_volume_hardware(letter, drive_type == DRIVE_REMOVABLE)
        };

        drives.push(DriveInfo {
            letter,
            root_path: PathBuf::from(root_str),
            label,
            fs_name,
            total_bytes,
            free_bytes,
            hardware,
        });
    }

    drives
}

pub fn probe_volume_hardware(letter: char, is_removable: bool) -> DriveHardware {
    let volume_root = format!("{letter}:\\");
    let dev_path = to_wide_null(&format!("\\\\.\\{letter}:"));

    let handle: HANDLE = unsafe {
        CreateFileW(
            PCWSTR(dev_path.as_ptr()),
            0, // Metadata-only access: works without Admin rights!
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            None,
            OPEN_EXISTING,
            Default::default(),
            None,
        )
    }
    .unwrap_or(INVALID_HANDLE_VALUE);

    if handle == INVALID_HANDLE_VALUE || handle.is_invalid() {
        return DriveHardware {
            volume_root,
            physical_disk_id: None,
            media_class: if is_removable {
                MediaClass::UsbExternal
            } else {
                MediaClass::NetworkOrUnknown
            },
            bus_type: 0,
            incurs_seek_penalty: None,
        };
    }

    let mut physical_disk_id = None;
    let mut sdn = STORAGE_DEVICE_NUMBER::default();
    let mut bytes_returned = 0u32;
    let ok_sdn = unsafe {
        DeviceIoControl(
            handle,
            IOCTL_STORAGE_GET_DEVICE_NUMBER,
            None,
            0,
            Some(&mut sdn as *mut _ as *mut _),
            std::mem::size_of::<STORAGE_DEVICE_NUMBER>() as u32,
            Some(&mut bytes_returned),
            None,
        )
    };
    if ok_sdn.is_ok() {
        physical_disk_id = Some(sdn.DeviceNumber);
    }

    // Query BusType via StorageAdapterProperty
    let mut bus_type = 0u32;
    let mut adapter_query = STORAGE_PROPERTY_QUERY {
        PropertyId: StorageAdapterProperty,
        QueryType: PropertyStandardQuery,
        AdditionalParameters: [0],
    };
    let mut adapter_desc = STORAGE_ADAPTER_DESCRIPTOR::default();
    let ok_adapter = unsafe {
        DeviceIoControl(
            handle,
            IOCTL_STORAGE_QUERY_PROPERTY,
            Some(&mut adapter_query as *mut _ as *const _),
            std::mem::size_of::<STORAGE_PROPERTY_QUERY>() as u32,
            Some(&mut adapter_desc as *mut _ as *mut _),
            std::mem::size_of::<STORAGE_ADAPTER_DESCRIPTOR>() as u32,
            Some(&mut bytes_returned),
            None,
        )
    };
    if ok_adapter.is_ok() {
        bus_type = adapter_desc.BusType as u32;
    }

    // Query Seek Penalty via StorageDeviceSeekPenaltyProperty
    let mut incurs_seek_penalty = None;
    let mut seek_query = STORAGE_PROPERTY_QUERY {
        PropertyId: StorageDeviceSeekPenaltyProperty,
        QueryType: PropertyStandardQuery,
        AdditionalParameters: [0],
    };
    let mut seek_desc = DEVICE_SEEK_PENALTY_DESCRIPTOR::default();
    let ok_seek = unsafe {
        DeviceIoControl(
            handle,
            IOCTL_STORAGE_QUERY_PROPERTY,
            Some(&mut seek_query as *mut _ as *const _),
            std::mem::size_of::<STORAGE_PROPERTY_QUERY>() as u32,
            Some(&mut seek_desc as *mut _ as *mut _),
            std::mem::size_of::<DEVICE_SEEK_PENALTY_DESCRIPTOR>() as u32,
            Some(&mut bytes_returned),
            None,
        )
    };
    if ok_seek.is_ok() {
        incurs_seek_penalty = Some(seek_desc.IncursSeekPenalty.as_bool());
    }

    unsafe {
        let _ = CloseHandle(handle);
    }

    let media_class = if bus_type == BUS_TYPE_NVME {
        MediaClass::NvmeSsd
    } else if bus_type == BUS_TYPE_USB || is_removable {
        MediaClass::UsbExternal
    } else if incurs_seek_penalty == Some(true) {
        MediaClass::Hdd
    } else if bus_type == BUS_TYPE_SATA || incurs_seek_penalty == Some(false) {
        MediaClass::SataSsd
    } else {
        MediaClass::NetworkOrUnknown
    };

    DriveHardware {
        volume_root,
        physical_disk_id,
        media_class,
        bus_type,
        incurs_seek_penalty,
    }
}

pub fn extract_drive_letter(path: &Path) -> Option<char> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().ok()?.join(path)
    };
    for comp in abs.components() {
        if let Component::Prefix(prefix) = comp {
            let s = prefix.as_os_str().to_string_lossy();
            let trimmed = s.strip_prefix(r"\\?\").unwrap_or(&s);
            let mut chars = trimmed.chars();
            if let (Some(ch), Some(':')) = (chars.next(), chars.next()) {
                return Some(ch.to_ascii_uppercase());
            }
        }
    }
    None
}

pub fn probe_path_hardware(path: &Path) -> DriveHardware {
    if let Some(letter) = extract_drive_letter(path) {
        let root = format!("{letter}:\\");
        let root_w = to_wide_null(&root);
        let drive_type = unsafe { GetDriveTypeW(PCWSTR(root_w.as_ptr())) };
        if drive_type == DRIVE_REMOTE {
            return DriveHardware {
                volume_root: root,
                physical_disk_id: None,
                media_class: MediaClass::NetworkOrUnknown,
                bus_type: 0,
                incurs_seek_penalty: None,
            };
        }
        return probe_volume_hardware(letter, drive_type == DRIVE_REMOVABLE);
    }
    DriveHardware {
        volume_root: String::new(),
        physical_disk_id: None,
        media_class: MediaClass::NetworkOrUnknown,
        bus_type: 0,
        incurs_seek_penalty: None,
    }
}

pub fn resource_key_for_path(path: &Path) -> Option<ResourceKey> {
    let hw = probe_path_hardware(path);
    if let Some(id) = hw.physical_disk_id {
        return Some(ResourceKey::PhysicalDisk(id));
    }
    extract_drive_letter(path).map(ResourceKey::Volume)
}

pub fn get_free_space_for_path(path: &Path) -> Option<u64> {
    let target = if path.exists() {
        path.to_path_buf()
    } else if let Some(letter) = extract_drive_letter(path) {
        PathBuf::from(format!("{letter}:\\"))
    } else {
        return None;
    };
    let w = to_wide_null(&target.to_string_lossy());
    let mut free_avail = 0u64;
    let ok = unsafe { GetDiskFreeSpaceExW(PCWSTR(w.as_ptr()), Some(&mut free_avail), None, None) };
    if ok.is_ok() {
        Some(free_avail)
    } else {
        None
    }
}

/// Query the physical starting Logical Cluster Number (LCN) of a file on NTFS/FAT
/// using `FSCTL_GET_RETRIEVAL_POINTERS`. Uses `FILE_READ_ATTRIBUTES` so it succeeds
/// without Administrator privileges and never touches file data.
/// Returns `None` for MFT-resident tiny files, sparse files, or unsupported filesystems.
pub fn query_file_starting_lcn(path: &Path) -> Option<u64> {
    let wide = to_wide_null(&path.to_string_lossy());
    let handle: HANDLE = unsafe {
        CreateFileW(
            PCWSTR(wide.as_ptr()),
            FILE_READ_ATTRIBUTES.0,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            Default::default(),
            None,
        )
    }
    .unwrap_or(INVALID_HANDLE_VALUE);

    if handle == INVALID_HANDLE_VALUE || handle.is_invalid() {
        return None;
    }

    struct HandleGuard(HANDLE);
    impl Drop for HandleGuard {
        fn drop(&mut self) {
            unsafe {
                let _ = CloseHandle(self.0);
            }
        }
    }
    let _guard = HandleGuard(handle);

    let input = StartingVcnInputBuffer { starting_vcn: 0 };
    let mut out = RetrievalPointersBufferOne::default();
    let mut bytes_returned = 0u32;

    let res = unsafe {
        DeviceIoControl(
            handle,
            FSCTL_GET_RETRIEVAL_POINTERS,
            Some(&input as *const _ as *const _),
            std::mem::size_of::<StartingVcnInputBuffer>() as u32,
            Some(&mut out as *mut _ as *mut _),
            std::mem::size_of::<RetrievalPointersBufferOne>() as u32,
            Some(&mut bytes_returned),
            None,
        )
    };

    let more_data = windows::core::HRESULT::from_win32(ERROR_MORE_DATA_WIN32);
    let ok = res.is_ok() || res.err().map(|e| e.code() == more_data).unwrap_or(false);
    if ok && out.extent_count >= 1 && out.lcn >= 0 {
        Some(out.lcn as u64)
    } else {
        None
    }
}
